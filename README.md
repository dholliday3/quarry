# Quarry

Quarry is a permission-aware search service for AI agents: a lighter,
self-hosted alternative to Onyx's knowledge layer. It syncs documents from
your systems (folders, Slack, Google Drive, GitHub, Intercom, or anything that can push),
remembers who may read each one, and answers searches with only what the
person asking may see. Agents reach it over HTTP, MCP, or OpenComputer's
memory API.

It is one Go binary and Postgres, which both stores the records and serves
the search index, or, for a person or a small team, one Go binary and one
SQLite file (see [Running on SQLite](#running-on-sqlite)).

## Try it

```
docker compose up --build
```

This starts ParadeDB (Postgres with pgvector and pg_search), Quarry, and a
seed script that indexes a sample folder and wiki, then prints what four
people find for the same searches and a service token for your agent.
Quarry answers on http://localhost:7700, with the admin token
`qry_local_admin_token_change_me` (Quarry warns at start while that
published value is in use; see [Admin token](#admin-token)). Set
`QUARRY_EMBEDDINGS_URL`,
`QUARRY_EMBEDDINGS_MODEL` and `QUARRY_EMBEDDINGS_KEY` to use a real
embedding model; without them it uses an offline hashing embedder that
matches shared words only.

## How it works

1. **Sync.** A connector returns batches of events (upsert, delete, retain,
   group membership). The sync runner takes the source's lease in Postgres,
   applies each batch, and saves the cursor after it, so a run that stops
   resumes where it left off and two servers never sync one source at once.
   Writes from a run that lost its lease are refused. See
   [docs/connectors.md](docs/connectors.md).
2. **Index.** Documents are chunked into passages, embedded, and written to
   Postgres with their ACL in one transaction. Every passage's vector
   carries its document's title and source, so a passage deep in a long
   document still matches a question about that document. Unchanged
   documents are skipped; a permissions-only change is applied without
   re-embedding.
3. **Search.** A person is expanded to the tokens they hold (`public`,
   `user:`, `domain:`, and the groups sources report). Keyword (BM25) and
   vector searches run with that filter, and any source, date or author
   filter, inside the index and are fused.
   Every hit is then checked against its stored document, so a search that
   races a delete or a permission change never shows something a person
   has lost access to.

## Search backends

| Postgres | Keyword | Vector | Notes |
| --- | --- | --- | --- |
| With pg_search (ParadeDB) | BM25 (Tantivy), permission filters pushed into the index | pgvector HNSW | Default in compose. |
| Without pg_search | Postgres full-text ranking | pgvector HNSW | Works on any Postgres with pgvector, but weaker and slower at scale; `QUARRY_SEARCH_REQUIRE_BM25=true` refuses it. |

`bench/` measures them; see [bench/README.md](bench/README.md) for the gates
and latest numbers.

## Running on SQLite

```
QUARRY_DATABASE_URL=sqlite:///var/lib/quarry/quarry.db quarry serve
```

`sqlite:///absolute/path.db` or `sqlite:relative/path.db` (`file:` works
the same) runs the whole server on one SQLite file, created on first start:
records, keyword search (FTS5 BM25) and vector search, with no database
server. Every feature works as on Postgres: all sources and connectors,
sync leases and history, push, tokens, secrets, the search log, MCP and
memory. It suits a person or a small team, up to a few hundred thousand
passages; `quarry-advise` says which tier fits a workspace, and
[docs/sqlite-tier.md](docs/sqlite-tier.md) has the design and numbers.

In the Docker image, mount a volume at `/data` (owned by the image's
nonroot user) and set `QUARRY_DATABASE_URL=sqlite:///data/quarry.db`:

```
docker run -v quarry-data:/data -e QUARRY_DATABASE_URL=sqlite:///data/quarry.db \
  -e QUARRY_ADMIN_TOKEN=... -p 127.0.0.1:7700:7700 quarry
```

One process serves the file: a second server, or `quarry token create`
while the server runs, stops with "open in another process". Create tokens
over the API (`POST /v1/tokens`) while it runs, or stop it first. There is
no migration between the two tiers yet.

## Content modes

Each source keeps full text (`full`, the default) or only what search needs
(`index_only`): passages, embeddings, ACLs and metadata. For index-only
sources, fetching a document reads it live from the source with its current
permissions.

## API

Every request but `/healthz`, `/readyz` and the Slack webhook carries
`Authorization: Bearer <token>`. Quarry speaks plain HTTP, so anywhere
beyond one machine put TLS in front of it (a reverse proxy or load
balancer): a bearer token on the wire is as good as a password. Errors,
unknown routes and wrong methods included, are
`{"error": {"code", "message"}}`. Token kinds:

| Kind | Can |
| --- | --- |
| `admin` | Manage its tenant: sources, tokens, secrets, principals, partitions. |
| `service` | An agent platform: search and fetch as the person named in `X-Quarry-Principal` (public documents only without it); use memory partitions. |
| `user` | Search and fetch as its own person only. |
| `connector` | Push events to one push source, and members of `group:<that source's name>:…`, nothing else. |

A service or user token can be limited to some sources, named by id or
exact name (`"sources"` when creating it, or `quarry token create -sources
hr-wiki,eng-drive`). It then searches, fetches, recalls and lists only
those, whatever else the person could see, so one agent can get the HR wiki
and another only engineering.

| Route | |
| --- | --- |
| `GET /healthz`, `GET /readyz` | Liveness (the process answers) and readiness (it also reaches its database within 2 seconds; 503 otherwise, and while shutting down). No token. |
| `POST /v1/search` | `{query, limit, mode: hybrid\|keyword\|vector, sources, updated_after, updated_before, authors, recency_boost, assist}`. The query is up to 4 KB, `sources` and `authors` up to 50 values each, the body up to 64 KB (the same limits apply to the MCP and memory search tool). Sources by id, name or kind (`slack`); dates as RFC 3339 or `2026-12-01`; `recency_boost` 0 (default) to 1 ranks newer documents higher. `assist: true` asks the configured language model to rephrase the question and pick the results; the response then carries `assist` with the model, milliseconds, model calls and tokens, and returns at most 20 documents. If a model step fails or runs out of time, it returns plain results and names the step in `assist.error`. Not offered on `/oc/memory`, whose deadline is too short. |
| `GET /v1/documents/{id}` | Full text, if the person may see it. |
| `GET, POST /v1/sources`, `DELETE /v1/sources/{id}`, `POST /v1/sources/{id}/sync` | Sources. |
| `POST /v1/sources/{id}/documents` | Push events to a push source. |
| `GET /v1/status` | Each source's state (ok, syncing, failing, stale, never), lag, documents, last error and last run; the search index; the last day's searches. |
| `GET /v1/sources/{id}/runs?limit=` | A source's last sync runs, newest first: 20 by default, `limit` up to 50 (the most kept). |
| `GET /v1/search-log?since=&limit=` | Recent searches: who, what, filters, results, time taken. |
| `GET, POST /v1/tokens`, `DELETE /v1/tokens/{id}` | Tokens. |
| `GET /v1/secrets`, `PUT, DELETE /v1/secrets/{name}` | Encrypted secrets for source configs (`secret:NAME`). |
| `PUT /v1/principals/{email}`, `PUT /v1/partitions/{partition}` | Names; memory partition to person bindings. |
| `POST /v1/webhooks/slack/{source_id}` | Slack Events API, signature checked. An unknown source, or one without a usable signing secret, gets the same 401 as a bad signature. |
| `POST /mcp` | MCP (streamable HTTP): tools `search` and `fetch`. |
| `POST /oc/memory` | OpenComputer httpMemory v1: `recall` and tools. `recall` searches the first 4 KB of the input text, cut at a character boundary, rather than refusing a longer message; the memory search tool refuses a query over 4 KB, as `/v1/search` does. |

## Configuration

| Variable | Default | |
| --- | --- | --- |
| `QUARRY_DATABASE_URL` | (required) | Postgres with pgvector, or a SQLite file: `sqlite:///absolute/path.db` or `sqlite:relative/path.db`. |
| `QUARRY_ADDR` | `127.0.0.1:7700` | Listen address. The Docker image sets `0.0.0.0:7700`. |
| `QUARRY_ADMIN_TOKEN` | | Imported as an admin token when the server starts (24+ characters); changing it revokes the previous one. Every server on one database must share the value. See [Admin token](#admin-token). |
| `QUARRY_MASTER_KEY` | | 64 hex characters; enables stored secrets. |
| `QUARRY_FILES_ROOT` | | Folder that `files` sources must live under; unset disables them. |
| `QUARRY_EMBEDDINGS_URL`, `_MODEL`, `_KEY` | | Any OpenAI-compatible embeddings endpoint (OpenAI, Text Embeddings Inference, Ollama, vLLM): an http(s) URL and a model name, both or neither; a key needs the URL. |
| `QUARRY_EMBEDDINGS_QUERY_PREFIX`, `_PASSAGE_PREFIX` | | For models that expect them. |
| `QUARRY_EMBEDDINGS_CONCURRENCY` | 4 | Embedding requests in flight per batch being indexed, so up to this times `QUARRY_SYNC_WORKERS` at once. Raise it for a hosted API with high rate limits; set 1 for a small local model. |
| `QUARRY_FUSION`, `QUARRY_HYBRID_ALPHA` | `score`, 0.5 | How hybrid search merges keyword and vector results: `score` scales each list's scores to 0..1 and adds them, the vector list weighted by alpha (Onyx's method); `rrf` uses rank positions only. Responses carry ranks either way, never raw scores. |
| `QUARRY_QUERY_CACHE_SIZE`, `QUARRY_QUERY_CACHE_TTL_SECS` | 2000, 3600 | Query embeddings kept in memory, so a repeated search skips the model. A size of 0 turns the cache off; a TTL of 0 keeps entries until they're pushed out. |
| `QUARRY_MIN_SIMILARITY` | 0 (0.15 for the hash embedder) | Drop weaker vector matches. |
| `QUARRY_SEARCH_REQUIRE_BM25` | `false` | Refuse to start without pg_search (Postgres; SQLite always ranks with BM25). |
| `QUARRY_ASSIST_URL`, `_MODEL`, `_KEY` | | A chat model (any OpenAI-compatible endpoint, such as your gateway) for LLM-assisted search. Off unless a search asks for it with `assist: true`. The model sees only the question and the passages the person asking may read; expect a few seconds and two model calls per assisted search. |
| `QUARRY_ASSIST_CONCURRENCY` | 4 | Assisted searches running at once; past it a search waits, then gets 429. |
| `QUARRY_RERANK_PROVIDER`, `_KEY`, `_MODEL`, `_URL` | | `cohere`, `voyage` or `jina`, or any name with `_URL` set to a compatible endpoint. `_KEY`, `_MODEL` and `_URL` need a provider. |
| `QUARRY_SYNC_INTERVAL_SECS`, `QUARRY_SYNC_WORKERS` | 900, 2 | Scheduled sync: seconds between runs of each source (1 or more; scheduled syncs cannot be turned off), and sources syncing at once. |
| `QUARRY_SEARCH_LOG_DAYS` | 0 | Keep a log of searches (query up to 1,000 bytes, who, filters, results, time) this many days. 0 keeps none and deletes any kept before. |
| `QUARRY_ALLOW_CUSTOM_ENDPOINTS` | `false` | Let source configs point API base urls elsewhere (tests, proxies). |
| `QUARRY_DATABASE_POOL_SIZE` | 10 | Postgres connections (0 for the driver's default, at most 10000); on SQLite, connections serving searches (default: the CPU count, at most 4; writes always use one). |
| `QUARRY_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error`. Logs are JSON on stderr. |
| `QUARRY_TENANT` | `default` | The tenant the admin token, the CLI and webhooks act in. |
| `QUARRY_HASH_DIMS` | 256 | Vector size of the offline hashing embedder (1 or more), used when no embedding model is set. |

A database written by a pre-release build needs no manual steps: the
server upgrades it on start. It may first rebuild the BM25 index (searches
wait while it builds on a large index), then, in the background while it
already answers, fills passage dates and authors and rebuilds passages in
the current format: full-text sources from the text the database holds,
index-only sources by crawling them again (an index-only push source keeps
its older passages until its documents are pushed again). Stop older
servers first, since they write passages in the old format.

Commands: `quarry serve`, `quarry token create -kind ...`, `quarry
healthcheck` (exit 0 if the server on `QUARRY_ADDR` is ready; the Docker
image's `HEALTHCHECK`), `quarry version` (also `--version`, `-v`).

On SIGTERM or Ctrl-C the server stops scheduled and requested syncs
(each releases its lease and records its run), gives requests under way
5 seconds to finish, cancels the rest, writes the search log (waiting at
most 3 seconds on the database) and closes the database. A second Ctrl-C ends it at once.

### Admin token

`QUARRY_ADMIN_TOKEN` is imported as an admin token, labelled
`QUARRY_ADMIN_TOKEN`, each time `quarry serve` starts; other commands,
such as `quarry token create`, do not read it. To rotate it, set a new
value and restart: the import revokes the tenant's other admin tokens with
that label, so the old value stops working as soon as a server starts
with the new one. Every server on one Postgres database must therefore
share one value: a replica started with another revokes the others' token,
and they then refuse to restart with it. Change it on all of them at once.
A value that was revoked cannot be brought back (the server refuses to
start with it), and one already used by another token is refused too.
Admin tokens made over the API keep working unless they carry the same
label.

Upgrading from a build before rotation: if you revoked the token
`QUARRY_ADMIN_TOKEN` made over the API but left the variable set, the
server now refuses to start rather than run with an admin token that does
not work. Unset the variable or set a new value.

The compose file's
`qry_local_admin_token_change_me` is public: Quarry warns at start while it
is in use, and logs an error if it also listens beyond loopback.

## Development

```
export QUARRY_TEST_DATABASE_URL=postgres://...      # Postgres with pgvector, ideally ParadeDB
go test ./...
```

Database tests skip without `QUARRY_TEST_DATABASE_URL` (and fail in CI).

| Package | |
| --- | --- |
| `model`, `acl` | Records and permission tokens. |
| `store` | Postgres records, sync leases; `store.Backend` is the interface other storage implements. |
| `search`, `search/postgres` | The search index interface and the Postgres index. |
| `sqlite` | The SQLite tier: records and search index in one file. |
| `engine` | Applying events, search, fetch, content modes. |
| `connector`, `connector/conformance`, `connectors/*` | The connector contract, its conformance check, and the built-in connectors. |
| `syncer`, `secrets` | The sync runner; encrypted secrets and config references. |
| `api` | REST, MCP, httpMemory, webhooks, auth. |
| `parse`, `chunk`, `embed`, `rerank` | Text extraction, chunking, embeddings, reranking. |
| `bench`, `cmd/quarry-bench` | The quality and speed benchmark. |
| `cmd/quarry` | The server. |

The first version, in Rust, is kept under `reference/rust` for comparison,
with a review of it in `reference/review-2026-12-13.md`.
