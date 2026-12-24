package engine

import (
	"context"
	"fmt"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// metaPassageFormat records, per tenant, the passage format its index holds
// and the embedding model its vectors came from.
func metaPassageFormat(tenantID string) string { return "passage_format:" + tenantID }

// indexFormat is what metaPassageFormat holds: a new passage format or a
// new embedding model both mean every passage must be rebuilt, because
// vector search only compares vectors of the model it embeds queries with.
func (e *Engine) indexFormat() string { return passageFormat + " " + e.Embedder.Model() }

// upgradeBatch is how many documents are re-embedded per write.
const upgradeBatch = 100

// Upgrade brings a tenant's passages to the current format after an
// upgrade changed how passages are built, or the embedding model changed. Sources that keep full text are
// re-embedded from what Postgres holds, without calling the source. Index-
// only sources are crawled again from the start. An index-only push source
// cannot be rebuilt here; its documents keep their older passages until
// they are pushed again, and the log says so. Safe to run again: documents
// already in the new format are skipped as unchanged.
//
// It then does the same for documents whose vectors are of another size than
// the model gives queries (see rebuildWrongSizes).
func (e *Engine) Upgrade(ctx context.Context, tenantID string) error {
	m, ok := e.Store.(store.Meta)
	if !ok {
		return nil
	}
	if err := e.upgradeFormat(ctx, m, tenantID); err != nil {
		return err
	}
	return e.rebuildWrongSizes(ctx, m, tenantID)
}

func (e *Engine) upgradeFormat(ctx context.Context, m store.Meta, tenantID string) error {
	key := metaPassageFormat(tenantID)
	have, err := m.Meta(ctx, key)
	if err != nil {
		return err
	}
	want := e.indexFormat()
	switch have {
	case want:
		return nil
	case passageFormat:
		// Recorded before the marker named the model. The passages say
		// which model embedded them: if it is this one, nothing needs
		// rebuilding.
		other, err := m.OtherModels(ctx, tenantID, e.Embedder.Model())
		if err != nil {
			return err
		}
		if !other {
			return m.SetMeta(ctx, key, want)
		}
	}
	counts, err := e.Store.DocumentCounts(ctx, tenantID)
	if err != nil {
		return err
	}
	srcs, err := e.Store.ListSources(ctx, tenantID)
	if err != nil {
		return err
	}
	for _, src := range srcs {
		if counts[src.ID] == 0 {
			continue
		}
		if err := e.rebuild(ctx, m, src); err != nil {
			return err
		}
	}
	return m.SetMeta(ctx, key, want)
}

// rebuild indexes again the documents of a source whose content hash no
// longer matches how they would be indexed now.
func (e *Engine) rebuild(ctx context.Context, m store.Meta, src model.Source) error {
	switch {
	case src.ContentMode == model.IndexOnly && src.Kind == "push":
		e.Log.Warn("an index-only push source keeps its older passages until its documents are pushed again", "source", src.Name)
	case src.ContentMode == model.IndexOnly:
		if err := m.ResetCursor(ctx, src.TenantID, src.ID); err != nil {
			return fmt.Errorf("source %s: %w", src.Name, err)
		}
		e.Log.Info("upgrade: crawling an index-only source again to rebuild its passages", "source", src.Name)
	default:
		n, err := e.reembed(ctx, src)
		if err != nil {
			return fmt.Errorf("source %s: %w", src.Name, err)
		}
		e.Log.Info("upgrade: rebuilt passages from stored text", "source", src.Name, "documents", n)
	}
	return nil
}

// reembed rewrites a full-text source's passages from its stored
// documents. It runs while syncs and pushes write the same source, so each
// rewrite is conditional (store.DocumentWrite.Expect): a document deleted,
// rewritten or given new permissions since it was read is left to that
// newer change.
func (e *Engine) reembed(ctx context.Context, src model.Source) (int, error) {
	ids, err := e.Store.ExternalIDs(ctx, src.ID)
	if err != nil {
		return 0, err
	}
	done := 0
	for start := 0; start < len(ids); start += upgradeBatch {
		batch := ids[start:min(start+upgradeBatch, len(ids))]
		docIDs := make([]string, len(batch))
		for i, ext := range batch {
			docIDs[i] = model.DocumentID(src.ID, ext)
		}
		docs, err := e.Store.Documents(ctx, src.TenantID, docIDs, true)
		if err != nil {
			return done, err
		}
		rewrite := make([]connector.Document, 0, len(docs))
		expect := make(map[string]store.DocState, len(docs))
		for _, id := range docIDs {
			d, ok := docs[id]
			if !ok {
				continue // deleted since the listing
			}
			expect[id] = store.DocState{ContentHash: d.ContentHash, ACL: d.ACL, VersionHash: d.VersionHash}
			rewrite = append(rewrite, connector.Document{ExternalID: d.ExternalID, Title: d.Title, Text: d.Body,
				URL: d.URL, Author: d.Author, UpdatedAt: d.UpdatedAt, ACL: d.ACL})
		}
		up, _, _, err := e.upsertExpecting(ctx, store.Fence{}, src, rewrite, expect, nil)
		if err != nil {
			return done, err
		}
		done += up
	}
	return done, nil
}
