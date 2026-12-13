# Quarry

A permission-aware knowledge layer for agents, in one Rust binary. It syncs a
company's tools, indexes them with who may see what, and answers searches over
MCP, a plain HTTP API, and OpenComputer's `httpMemory` contract. Quarry is a
working name.

Design notes: [Quarry: architecture and first-version scope](https://claude.ai/artifact/YBRd5aNmqSRiGYEHEnT2wm).

## What is built

- **One process, embedded storage:** SQLite (records, permissions, tokens,
  encrypted secrets), Tantivy (BM25 keyword index) and a vector index per
  workspace: an exact scan for small workspaces, switching to HNSW above
  20,000 passages. No Postgres, Redis, Vespa or queue to run.
- **Hybrid search:** keyword and vector candidates, filtered by permission
  before ranking, merged with reciprocal rank fusion, one hit per document,
  then an optional reranker (Cohere, Voyage or Jina).
- **Permissions:** every document carries ACL tokens (`public`,
  `user:<email>`, `domain:<domain>`, `group:<source>:<id>`); a person is
  expanded to their tokens, and a document they can't open is never returned.
- **Interfaces:** `/v1` JSON API, `/mcp` (stateless Streamable HTTP with
  `search`, `fetch`, `list_sources`), and `/oc/memory` (OpenComputer's
  `httpMemory`: `recall` and tools).
- **Connectors:** a folder of files, Slack (with near-instant updates through
  the Events API), Google Drive (My Drive and shared drives, with the
  changes feed) and Google Groups. Any other system can send documents to a
  `push` source over HTTP, in any language.
- **File formats:** Markdown, text, HTML, PDF, Word, PowerPoint, OpenDocument,
  Excel and CSV.
- **Embeddings:** any OpenAI-compatible endpoint, or an offline hashing
  embedder when none is set (keyword-like; for trials and tests).

Not built yet: Notion, GitHub, Linear, HubSpot, Confluence and Jira
connectors, per-tenant limits, a backup command, OCR for scanned PDFs, and an
admin UI.

## Connectors plug into one contract

[`docs/connectors.md`](docs/connectors.md) is the contract: the events a
connector sends (documents with ACLs, deletions, group memberships), how
batches and cursors are applied, and the push API. A built-in Rust connector
and an external one in any language send the same events.

`tests/conformance` proves it: one scenario (full sync, a sync with nothing
new, edits, a sharing change, a team change, a deletion) that every connector
runs against a fake of its own system, checking after each step that each of
four people finds exactly what the source lets them open. It runs today for
files, Slack, Google Drive with Groups, a Python push connector
([`examples/push-connector`](examples/push-connector/push_connector.py)) and
an example Rust connector. A new connector is done when it passes.

## Tests

`cargo test` runs 46 tests with no network or keys: unit tests, each
connector against a fake API, the conformance suite, and an end-to-end test
that starts the real binary, indexes Markdown, PDF, Word and pushed pages,
and checks who finds what over HTTP, MCP and `httpMemory`, then restarts and
checks again.

`cargo test --test live -- --ignored` runs checks against real services when
their keys are set; [`tests/live.rs`](tests/live.rs) lists the variables.

## Run it

```sh
cargo build --release
export QUARRY_DATA=./data
export QUARRY_EMBEDDINGS_URL=https://api.openai.com/v1   # optional
export QUARRY_EMBEDDINGS_KEY=sk-...                      # optional
export QUARRY_MASTER_KEY=$(openssl rand -hex 32)          # optional: stored secrets
./target/release/quarry serve      # prints the first admin token once
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `QUARRY_DATA` | `./data` | Data folder: `quarry.db` and `tenants/<id>/` |
| `QUARRY_ADDR` | `127.0.0.1:7700` | Listen address |
| `QUARRY_SYNC_INTERVAL_SECS` | `900` | How often each source is pulled |
| `QUARRY_EMBEDDINGS_URL` | unset | OpenAI-compatible base URL; unset uses the offline embedder |
| `QUARRY_EMBEDDINGS_MODEL` | `text-embedding-3-small` | Embedding model |
| `QUARRY_EMBEDDINGS_KEY` | unset | Bearer key for the embeddings endpoint |
| `QUARRY_MIN_SIMILARITY` | `0.25` | Vector matches below this cosine are dropped |
| `QUARRY_RERANK_PROVIDER` | unset | `cohere`, `voyage` or `jina`; unset skips reranking |
| `QUARRY_RERANK_KEY`, `_MODEL`, `_URL` | unset | Reranker key, and optional model and endpoint |
| `QUARRY_MASTER_KEY` | unset | 64 hex characters; enables `PUT /v1/secrets`, stored encrypted |
| `QUARRY_HNSW_THRESHOLD` | `20000` | Passages per workspace before the HNSW index is used |
| `QUARRY_LOG` | `quarry=info` | Log filter (logs go to stderr) |

CLI: `quarry tenant-create`, `token-create --tenant <t> --kind admin|service|user [--principal <email>]`,
`source-add`, `sync`, `search --as <email> "<query>"`.

## Connect sources

Secrets in a source's config are references: `env:NAME` reads an environment
variable, and `secret:NAME` reads a secret stored with
`PUT /v1/secrets/{name} {"value": "..."}` (encrypted with `QUARRY_MASTER_KEY`).

```sh
# A folder. A .quarry-acl file (one token per line) sets who can see its folder.
curl -X POST localhost:7700/v1/sources -H "authorization: Bearer $ADMIN" \
  -H 'content-type: application/json' \
  -d '{"kind":"files","name":"handbook","config":{"path":"/srv/handbook","url_prefix":"https://github.com/acme/handbook/blob/main"}}'

# Slack. Bot scopes: channels:read, channels:history, users:read, users:read.email
# (and groups:read, groups:history for include_private). Invite the bot to the channels to index.
# For near-instant updates, point the app's Event Subscriptions at
# /v1/webhooks/slack/{source_id} and add the signing secret.
curl -X POST localhost:7700/v1/sources -H "authorization: Bearer $ADMIN" \
  -H 'content-type: application/json' \
  -d '{"kind":"slack","name":"slack","config":{"token":"secret:SLACK_BOT_TOKEN","signing_secret":"secret:SLACK_SIGNING_SECRET","include_private":true}}'

# Google Drive and Groups, with a service account that has domain-wide delegation
# (scopes drive.readonly, admin.directory.user.readonly, admin.directory.group.readonly).
curl -X POST localhost:7700/v1/sources -H "authorization: Bearer $ADMIN" \
  -H 'content-type: application/json' \
  -d '{"kind":"google_drive","name":"drive","config":{"service_account":"secret:GOOGLE_SA","all_users":true,"admin":"admin@acme.com"}}'
curl -X POST localhost:7700/v1/sources -H "authorization: Bearer $ADMIN" \
  -H 'content-type: application/json' \
  -d '{"kind":"google_groups","name":"groups","config":{"service_account":"secret:GOOGLE_SA","admin":"admin@acme.com"}}'

# Anything else: create a push source and send it events (docs/connectors.md).
curl -X POST localhost:7700/v1/sources -H "authorization: Bearer $ADMIN" \
  -H 'content-type: application/json' -d '{"kind":"push","name":"wiki"}'
```

## Plug into an agent platform

**OpenComputer agents (MCP).** The edge injects the token; the agent never sees it.

```ts
const quarryAuth = defineConnection({
  id: "quarry",
  origin: "https://quarry.example.com",
  headers: { Authorization: bearer(useSecret("QUARRY_TOKEN")) },
});
const knowledge = defineMcpServer({ id: "knowledge", url: "https://quarry.example.com/mcp", connection: quarryAuth });

export default function Agent() {
  useMcpServer(knowledge);
  return "Search company knowledge before answering questions about how we work.";
}
```

A connection's headers are fixed per deployment, so over MCP an agent acts for
one identity: a `service` token sees workspace-wide documents, and a `user`
token sees what that person can.

**OpenComputer agents (`httpMemory`, a preview contract there).** Recall runs
before every model request. Requests carry an opaque partition per memory
namespace; bind it to a person with
`PUT /v1/partitions/{partition} {"email": "..."}`. Unbound partitions see
workspace-wide documents only.

```ts
const company = defineMemory({
  id: "company-knowledge",
  description: "Passages from the company's tools that match the request.",
  provider: httpMemory({
    connection: defineConnection({ id: "quarry-memory", origin: "https://quarry.example.com", methods: ["POST"], pathPrefix: "/oc/memory",
      headers: { Authorization: bearer(useSecret("QUARRY_TOKEN")) } }),
    path: "/oc/memory",
    tools: [
      { name: "search", description: "Search company knowledge.", access: "read",
        input: { type: "object", properties: { query: { type: "string" } }, required: ["query"], additionalProperties: false } },
      { name: "fetch", description: "Read one document by id.", access: "read",
        input: { type: "object", properties: { id: { type: "string" } }, required: ["id"], additionalProperties: false } },
    ],
  }),
});
```

**Platforms that know the user (Connie and the like).** Call `/v1/search` or
`/mcp` with a `service` token and `X-Quarry-Principal: <email>` for each
request.

## HTTP API

| Route | Token | Purpose |
| --- | --- | --- |
| `POST /v1/search` | any | `{query, limit?, sources?, updated_after?}` → `{results}` |
| `GET /v1/documents/{id}` | any | Full text; not permitted reads as 404 |
| `GET /v1/sources` | any | Sources, counts, last sync, whether syncing (config for admins) |
| `POST /v1/sources` | admin | `{kind, name, config}` |
| `POST /v1/sources/{id}/sync` | admin | Start a sync now |
| `POST /v1/sources/{id}/documents` | admin | Push events: `{upsert, delete, retain, retain_range, groups, people}` |
| `PUT /v1/principals/{email}` | admin | `{groups, name?}`: groups given by hand |
| `PUT /v1/partitions/{partition}` | admin | `{email, access?}`: bind an `httpMemory` partition |
| `GET /v1/secrets`, `PUT /v1/secrets/{name}` | admin | List secret names; store one, encrypted |
| `POST /v1/webhooks/slack/{source_id}` | Slack signature | Slack Events API |
| `POST /mcp` | any | MCP JSON-RPC |
| `POST /oc/memory` | any | OpenComputer `httpMemory` v1 |

Tokens: `admin` manages sources; `service` searches for the person named in
`X-Quarry-Principal` (or nobody); `user` is bound to one person.

## Layout

- `src/engine.rs`: ingest pipeline, permission expansion, hybrid search
- `src/db.rs`: SQLite schema and queries
- `src/index/`: Tantivy keyword index; exact and HNSW vector index
- `src/parse.rs`: text from PDF, Office, HTML and other files
- `src/rerank.rs`, `src/secrets.rs`: reranker plug-in point; encrypted secrets
- `src/connectors/`: the connector trait and events, files, Slack, Google
- `src/sync.rs`: batch runner, event application and scheduler
- `src/api/`: `/v1`, `/mcp`, `/oc/memory`, webhooks
- `tests/conformance/`: the connector conformance suite
- `docs/connectors.md`: the connector contract
