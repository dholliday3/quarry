package engine

import (
	"context"
	"fmt"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// metaPassageFormat records, per tenant, the passage format its index holds.
func metaPassageFormat(tenantID string) string { return "passage_format:" + tenantID }

// upgradeBatch is how many documents are re-embedded per write.
const upgradeBatch = 100

// Upgrade brings a tenant's passages to the current format after an
// upgrade changed how passages are built. Sources that keep full text are
// re-embedded from what Postgres holds, without calling the source. Index-
// only sources are crawled again from the start. An index-only push source
// cannot be rebuilt here; its documents keep their older passages until
// they are pushed again, and the log says so. Safe to run again: documents
// already in the new format are skipped as unchanged.
func (e *Engine) Upgrade(ctx context.Context, tenantID string) error {
	m, ok := e.Store.(store.Meta)
	if !ok {
		return nil
	}
	key := metaPassageFormat(tenantID)
	have, err := m.Meta(ctx, key)
	if err != nil || have == passageFormat {
		return err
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
		switch {
		case src.ContentMode == model.IndexOnly && src.Kind == "push":
			e.Log.Warn("an index-only push source keeps its older passages until its documents are pushed again", "source", src.Name)
		case src.ContentMode == model.IndexOnly:
			if err := m.ResetCursor(ctx, tenantID, src.ID); err != nil {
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
	}
	return m.SetMeta(ctx, key, passageFormat)
}

// reembed rewrites a full-text source's passages from its stored
// documents. Writes are unfenced, like pushes: a sync running alongside
// writes the same documents with the same result.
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
		events := make([]connector.Event, 0, len(docs))
		for _, id := range docIDs {
			d, ok := docs[id]
			if !ok {
				continue // deleted since the listing
			}
			events = append(events, connector.Upsert{Doc: connector.Document{ExternalID: d.ExternalID, Title: d.Title, Text: d.Body,
				URL: d.URL, Author: d.Author, UpdatedAt: d.UpdatedAt, ACL: d.ACL}})
		}
		st, err := e.Apply(ctx, store.Fence{}, src.TenantID, src.ID, events)
		if err != nil {
			return done, err
		}
		done += st.Upserted
	}
	return done, nil
}
