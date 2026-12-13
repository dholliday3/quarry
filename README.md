# Quarry

A permission-aware knowledge layer for agents, in one Rust binary. It syncs a
company's tools, indexes them with who may see what, and answers searches over
MCP, a plain HTTP API, and OpenComputer's `httpMemory` contract. Quarry is a
working name.

Design notes: [Quarry: architecture and first-version scope](https://claude.ai/artifact/YBRd5aNmqSRiGYEHEnT2wm).

## What is built

- **One process, embedded storage:** SQLite (records, permissions, tokens),
  Tantivy (BM25 keyword index) and an exact in-memory vector index, per
  workspace. A small team's data runs in about 20 MB of memory.
- **Hybrid search:** keyword and vector candidates, filtered by permission
  before ranking, merged with reciprocal rank fusion, one hit per document.
- **Permissions:** every document carries ACL tokens (`public`,
  `user:<email>`, `domain:<domain>`, `group:<source>:<id>`); a person is
  expanded to their tokens, and a document they can't open is never returned.
- **Interfaces:** `/v1` JSON API, `/mcp` (stateless Streamable HTTP with
  `search`, `fetch`, `list_sources`), and `/oc/memory` (`recall` and tools).
- **Connectors:** a folder of files (with `.quarry-acl` files for
  permissions) and Slack (threads, public and private channels, guests
  excluded). A `push` source takes documents from a platform that already
  holds the OAuth tokens.
- **Embeddings:** any OpenAI-compatible endpoint, or an offline hashing
  embedder when none is set (keyword-like; for trials and tests).
- **Tests:** 26 tests, including end-to-end runs of both connectors (Slack
  against a fake Web API) and permission checks on every interface.

Not built yet: Google Drive, Notion, GitHub, Linear and HubSpot connectors,
webhooks, encrypted secret storage, per-tenant limits, backups command, an
HNSW index for large corpora, PDF and Office text. A lost keyword index rebuilds from SQLite on start.

## Run it

```sh
cargo build --release
export QUARRY_DATA=./data
export QUARRY_EMBEDDINGS_URL=https://api.openai.com/v1   # optional
export QUARRY_EMBEDDINGS_KEY=sk-...                      # optional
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
| `QUARRY_LOG` | `quarry=info` | Log filter |

CLI: `quarry tenant-create`, `token-create --tenant <t> --kind admin|service|user [--principal <email>]`,
`source-add`, `sync`, `search --as <email> "<query>"`.

## Connect sources

```sh
# A folder. A .quarry-acl file (one token per line) sets who can see its folder.
curl -X POST localhost:7700/v1/sources -H "authorization: Bearer $ADMIN" \
  -H 'content-type: application/json' \
  -d '{"kind":"files","name":"handbook","config":{"path":"/srv/handbook","url_prefix":"https://github.com/acme/handbook/blob/main"}}'

# Slack. Bot scopes: channels:read, channels:history, users:read, users:read.email
# (and groups:read, groups:history for include_private). Invite the bot to the channels to index.
curl -X POST localhost:7700/v1/sources -H "authorization: Bearer $ADMIN" \
  -H 'content-type: application/json' \
  -d '{"kind":"slack","name":"slack","config":{"token":"env:SLACK_BOT_TOKEN","include_private":false}}'

curl -X POST localhost:7700/v1/sources/slack/sync -H "authorization: Bearer $ADMIN"
```

Secrets are references: `env:NAME` reads the variable at sync time.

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
| `GET /v1/sources` | any | Sources, counts, last sync (config for admins) |
| `POST /v1/sources` | admin | `{kind, name, config}` |
| `POST /v1/sources/{id}/sync` | admin | Start a sync now |
| `POST /v1/sources/{id}/documents` | admin | `{upsert: [...], delete: [external ids]}` |
| `PUT /v1/principals/{email}` | admin | `{groups, name?}`: groups given by hand |
| `PUT /v1/partitions/{partition}` | admin | `{email, access?}`: bind an `httpMemory` partition |
| `POST /mcp` | any | MCP JSON-RPC |
| `POST /oc/memory` | any | OpenComputer `httpMemory` v1 |

Tokens: `admin` manages sources; `service` searches for the person named in
`X-Quarry-Principal` (or nobody); `user` is bound to one person.

## Layout

- `src/engine.rs`: ingest pipeline, permission expansion, hybrid search
- `src/db.rs`: SQLite schema and queries
- `src/index/`: Tantivy keyword index and the vector index trait
- `src/connectors/`: connector trait, HTTP helpers, files, Slack
- `src/sync.rs`: batch runner and scheduler
- `src/api/`: `/v1`, `/mcp`, `/oc/memory`
