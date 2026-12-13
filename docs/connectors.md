# Connectors

A connector brings one source system's documents, and who may read them, into
Quarry. Quarry's core knows nothing about Slack or Drive: it only applies the
**events** below. A connector can be built in (Rust, in `src/connectors`) or
run anywhere and send the same events over HTTP to a `push` source.

Every connector, of either kind, passes the same conformance suite
(`tests/conformance`). Passing it is what "plugs into the core" means.

## The model

**A document** is one searchable thing in the source: a file, a thread, a page.

| Field | Meaning |
| --- | --- |
| `external_id` | The source's own id. Stable for the document's life, unique within the source. |
| `title` | Shown in results; weighted above the body in keyword search. |
| `text` | Plain text. Or send `file` (`name`, `content_base64`) and Quarry extracts the text from PDF, Word, PowerPoint, OpenDocument, spreadsheets, HTML, Markdown or plain text. |
| `url`, `author`, `updated_at` | Optional. `updated_at` is Unix seconds. |
| `acl` | Who may read it: the full list of tokens, replacing the previous list. |

**ACL tokens.** A person may read a document when they hold at least one of its tokens.

| Token | Held by |
| --- | --- |
| `public` | Everyone in the tenant. |
| `user:<email>` | That person. |
| `domain:<example.com>` | Everyone whose email is at that domain. |
| `group:<namespace>:<id>` | The members the source reports for that group. Use your own namespace (`group:slack:…`, `group:google:…`). |

A connector maps the source's own permissions to these tokens, from the
source's authoritative data, and never widens them. When it cannot read a
document's permissions, the document is visible only to the people it knows
can open it, never to everyone.

## Events

A connector returns **batches**. Each batch holds events, a cursor, and
whether another batch follows in this run.

| Event | Effect |
| --- | --- |
| `Upsert(document)` | Add or replace the document. Unchanged text and ACL is a no-op; a changed ACL alone is applied without re-embedding. |
| `Delete(external_id)` | Remove one document. Unknown ids are ignored. |
| `Retain(ids)` | These are all the documents the source has now; remove the rest of this source. |
| `RetainRange { from, to, keep }` | These are all the documents with `from <= external_id < to`; remove the others in that range. For a connector that reads one slice at a time, such as one channel's last week. |
| `Group { group, members }` | The full membership of a group token, as emails. Replaces what this source said before about that group. |
| `Person { email, name }` | A display name. |

How a batch is applied:

1. People and groups, then upserts, then deletes, then ranges, then `Retain`.
2. The cursor is saved only after the whole batch is applied. If a batch
   fails, the run stops with the error recorded on the source, and the next
   run starts from the last saved cursor.
3. A batch may be applied more than once (a crash between applying and
   saving). Events must be safe to repeat, which they are when each carries
   full state: the whole ACL, the whole membership.

A connector must report deletions in one of three ways: `Delete` when the
source reports them (a changes feed), `Retain` after a full listing, or
`RetainRange` after a full listing of a slice. It must only send `Retain` or
`RetainRange` after reading the whole set or slice; on any error, return the
error instead.

## Writing a built-in connector

1. Implement `connectors::Connector`: one method, `next_batch(cursor)`, that
   returns a `Batch`. Keep what you need between batches in the cursor (a
   JSON string is fine): a page token, a changes token, a timestamp.
2. Read secrets from the source config with `env:NAME` or `secret:NAME`
   references; `Engine::resolve_source` turns them into values before your
   connector is built.
3. Register the kind in `connectors::build`.
4. Add an adapter to `tests/conformance` (below) and a test line.

`tests/conformance/example.rs` is a complete example for a made-up "Notes"
service with a changes API: the connector itself is short, and the file also holds
its fake service and adapter. It also shows a failed run resuming from the last batch.

## Writing a connector in another language: the push API

Create a source of kind `push`, then send events to it:

```
POST /v1/sources/{source_id}/documents
Authorization: Bearer <admin token>
Content-Type: application/json

{
  "people":  [{ "email": "ana@acme.com", "name": "Ana Ruiz" }],
  "groups":  [{ "group": "group:wiki:eng", "members": ["ana@acme.com"] }],
  "upsert":  [{ "external_id": "42", "title": "Roadmap", "text": "...",
                "url": "https://wiki.example/42", "updated_at": 1765000000,
                "acl": ["group:wiki:eng"] }],
  "delete":  ["17"],
  "retain_range": { "from": "2026/", "to": "2027/", "keep": ["2026/a", "2026/b"] },
  "retain":  ["42", "43"]
}
```

Every field is optional. The events in one request are applied as one batch,
in the order above. The response counts what happened:
`{"indexed", "unchanged", "acl_updated", "deleted", "groups"}`.

Two ways to run a push connector:

- **Full state** (simplest, for sources up to tens of thousands of
  documents): on each run, send the groups, every document in pages, then
  `retain` with every id. Quarry skips unchanged documents, so a run with no
  changes costs one comparison per document.
  `examples/push-connector/push_connector.py` does this with only
  Python's standard library.
- **Incremental**: keep your own cursor, send only changed documents and
  `delete` for removed ones. Send a full-state run now and then to catch
  anything missed.

## The conformance suite

`cargo test --test conformance` runs one scenario against every connector,
each talking to a fake of its own system (a fake Slack Web API, a fake Google
Drive and Directory API, a folder on disk, the Python script over HTTP, and
the Rust example):

1. A full sync of four documents: one for everyone, one for one person, one
   for a team, one for two people.
2. A sync with nothing changed indexes and deletes nothing.
3. An edit and a new document: the new text is found and the old text is not.
4. A document is shared with someone else instead.
5. The team's membership changes.
6. A document is deleted.

After each step it searches, as each of four people, for a word only one
document holds, and checks that the people who find it are exactly the people
the source system lets open it.

To run your connector through it, write an `Adapter` (`setup` creates the
source and any fake server; `sync` brings Quarry in step with the shared
`Model` and returns what was indexed and deleted), then add a test line in
`tests/conformance/main.rs`. The fake serves the model in your system's own
terms, so the adapter is also a precise statement of how your connector maps
that system's permissions.

## Connectors today

| Kind | Source | Permissions from | Deletions by | Near-instant |
| --- | --- | --- | --- | --- |
| `files` | A folder | `.quarry-acl` files; groups from another source or the principals API | `Retain` | No; scheduled |
| `slack` | Slack public and private channels | Channel membership; guests excluded from public channels | `RetainRange` per channel window; whole channels when left | Events API webhook |
| `google_drive` | Google Drive, My Drive and shared drives | File permissions, read as the owner when needed | Changes feed | No; scheduled |
| `google_groups` | Google Workspace groups | Directory membership, nested groups flattened | Full membership each run | No; scheduled |
| `push` | Anything | Whatever the sender maps | Any | Whenever the sender sends |
