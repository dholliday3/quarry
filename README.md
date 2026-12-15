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
`{"error": {"code", "message"}}`. With `limits.requests_per_minute` set, a token over
its limit (any kind, connector and admin tokens included) gets 429 with `Retry-After` (off by default; a proxy in front
does real rate limiting). Token kinds:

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
| `POST /v1/search` | `{query, limit, mode: hybrid\|keyword\|vector, sources, updated_after, updated_before, authors, recency_boost, assist}`. By default the query is up to 4 KB, `sources` and `authors` up to 50 values each, the body up to 64 KB (the same limits apply to the MCP and memory search tool; see `limits.*` in [docs/settings.md](docs/settings.md)). Sources by id, name or kind (`slack`); dates as RFC 3339 or `2026-12-01`; `recency_boost` 0 (default) to 1 ranks newer documents higher. `assist: true` asks the configured language model to rephrase the question and pick the results; the response then carries `assist` with the model, milliseconds, model calls and tokens, and returns at most 20 documents (`assist.max_candidates`). If a model step fails or runs out of time, it returns plain results and names the step in `assist.error`. Not offered on `/oc/memory`, whose deadline is too short. |
| `GET /v1/documents/{id}` | Full text, if the person may see it. |
| `GET, POST /v1/sources`, `DELETE /v1/sources/{id}`, `POST /v1/sources/{id}/sync` | Sources. A service or user token lists only the sources in its scope holding a document its person may read (see `access.list_all_sources`). Admins also see each source's config, documents, sync state and prunes (`last_prune_at`, `last_prune_error`). |
| `PATCH /v1/sources/{id}` | `{name, config}`, either or both: rename a source, or replace its config whole. A config is checked as strictly as a new source's (unknown keys refused, secrets only as `secret:` or `env:` references). A changed config starts the source over: its cursor is cleared, a run under way is stopped, and a new run reads everything again, so a permission change reaches every document as it is read again. Push sources keep no cursor; their config change applies at once: group members a push source wrote in a namespace it may no longer define (one dropped from `group_namespaces`, or the one named like it after a rename) are removed, and a push under way gets 409 and is sent again under the new config. Content mode and kind cannot change. |
| `POST /v1/sources/{id}/documents` | Push events to a push source. |
| `GET /v1/status` | Each source's state (ok, syncing, failing, stale, never), lag, documents, last error and last run, and when it last pruned in full (`last_prune_at`) with what its last prune could not list (`last_prune_error`); the search index; the last day's searches. |
| `GET /v1/sources/{id}/runs?limit=` | A source's last sync runs, newest first: 20 by default, `limit` up to 50 (the most kept). |
| `GET /v1/search-log?since=&limit=` | Recent searches: who, what, filters, results, time taken. |
| `GET, POST /v1/tokens`, `DELETE /v1/tokens/{id}` | Tokens. |
| `GET /v1/secrets`, `PUT, DELETE /v1/secrets/{name}` | Encrypted secrets for source configs (`secret:NAME`). |
| `PUT /v1/principals/{email}`, `PUT /v1/partitions/{partition}` | Names; memory partition to person bindings. |
| `POST /v1/webhooks/slack/{source_id}` | Slack Events API, signature checked. An unknown source, or one without a usable signing secret, gets the same 401 as a bad signature. |
| `POST /mcp` | MCP (streamable HTTP): tools `search` and `fetch`. |
| `POST /oc/memory` | OpenComputer httpMemory v1: `recall` and tools. `recall` searches the first 4 KB of the input text, cut at a character boundary, rather than refusing a longer message; the memory search tool refuses a query over 4 KB, as `/v1/search` does. |

## Configuration

Quarry runs with safe, opinionated defaults; `QUARRY_DATABASE_URL` is the
only setting it needs. Every setting can be changed from a YAML settings
file (`QUARRY_CONFIG=/path/quarry.yaml` or `quarry serve --config
/path/quarry.yaml`) or from a `QUARRY_*` environment variable, which
overrides the file. [`quarry.example.yaml`](quarry.example.yaml) lists
every setting at its default, and [docs/settings.md](docs/settings.md)
says what each one does. `quarry settings` prints the settings in force
and where each came from, with secrets hidden.

The ones most installs set:

| Variable | File key | |
| --- | --- | --- |
| `QUARRY_DATABASE_URL` | `database.url` | Postgres with pgvector, or a SQLite file: `sqlite:///absolute/path.db`. |
| `QUARRY_ADMIN_TOKEN` | `auth.admin_token` | Imported as an admin token at start (24+ characters). See [Admin token](#admin-token). |
| `QUARRY_MASTER_KEY` | `auth.master_key` | 64 hex characters; enables stored secrets. |
| `QUARRY_EMBEDDINGS_URL`, `_MODEL`, `_KEY` | `embeddings.*` | Any OpenAI-compatible embeddings endpoint; without one, an offline hashing embedder that matches shared words only. |
| `QUARRY_FILES_ROOT` | `connectors.files.root` | Folder that `files` sources must live under; unset disables them. |

A misspelt key in the settings file stops the server with a message naming
it, so a typo cannot leave a wider default in force. Security-relevant
settings default to the safe side; loosening one is an opt-in that Quarry
logs a warning about at every start.

## Upgrading

Settings that were environment variables still are, with the same
meaning; a settings file is optional. A few defaults changed to the safe
side, and an existing install may notice them:

- **Files sources need an `acl`.** A `files` source that set no `acl`
  used to share every file no `.quarry-acl` covered with everyone. Now
  creating one without `acl` is refused, and one already stored without
  it stops syncing: its runs fail with "acl is required" in
  `GET /v1/status` and its run history. The documents it indexed before
  stay searchable with the access they had (public) until you fix the
  source or delete it, so check `GET /v1/status` for files sources failing
  this way after upgrading. Give it an `acl` with `PATCH /v1/sources/{id}` (such as
  `["public"]`, to keep sharing it with everyone), or set
  `connectors.files.default_acl` for every files source, a security
  opt-in that Quarry warns about at start.
- **Intercom conversations default to `assigned`.** An Intercom source
  that never set `conversation_access` used to let every teammate read
  every conversation (`workspace`). Now each conversation is for the team
  and teammate it is assigned to; unassigned ones stay with every
  teammate. Its next run hides the conversations it indexed and reads
  them again with the narrower access, so they are missing from search
  until each is read. To keep the old behaviour, set
  `"conversation_access": "workspace"` on the source, or
  `connectors.intercom.conversation_access: workspace` for every source;
  both are security opt-ins that Quarry warns about.
- **Source listings show only sources a person can read in.** A service
  or user token's `GET /v1/sources` used to list every source in its
  scope; now it lists those holding at least one document its person may
  read, and a search's `sources` filter naming any other is refused as if
  it did not exist. Admin tokens are unchanged.
  `access.list_all_sources: true` restores the old listing (a security
  opt-in).
- **Slack and Google Drive sources prune.** Every `prune_hours` they list
  everything at the source to remove what was deleted there and, for
  Drive, to refresh every file's permissions
  ([Deletions and pruning](docs/connectors.md#deletions-and-pruning)).
  The first run after upgrading prunes Drive: it lists every crawled
  user's own files and each shared drive once more (ids and permissions
  only). Slack's channels each get their first prune at a point spread
  over the following week, and a run spends at most 100 Slack calls on
  prunes, so new messages keep coming in meanwhile; each first prune lists
  the channel's history back to `max_history_days`, dropping older
  threads, and reads again every old thread that has replies, since when
  each was last read is not known. Later prunes re-read only threads
  changed since. `reconcile_hours` (GitHub, Intercom) is now
  called `prune_hours`; the old name keeps working.

A database written by a pre-release build needs no manual steps: the
server upgrades it on start. It may first rebuild the BM25 index (searches
wait while it builds on a large index), then, in the background while it
already answers, fills passage dates and authors and rebuilds passages in
the current format: full-text sources from the text the database holds,
index-only sources by crawling them again (an index-only push source keeps
its older passages until its documents are pushed again). Stop older
servers first, since they write passages in the old format. The first
start after this release also builds an index of document ACLs
(`documents_acl` in Postgres, `document_acl_token` in SQLite), which
speeds up listing the sources a person can read in; on a large database
writes wait while it builds.

Commands: `quarry serve`, `quarry token create -kind ...`, `quarry
settings` (also `quarry config show`), `quarry healthcheck` (exit 0 if
the server on `server.addr` is ready; the Docker image's `HEALTHCHECK`),
`quarry version` (also `--version`, `-v`). `serve`, `token create` and
`settings` take `--config <file>`.

On SIGTERM or Ctrl-C the server stops scheduled and requested syncs
(each releases its lease and records its run), gives requests under way
5 seconds (`server.shutdown_grace_secs`) to finish, cancels the rest, writes the search log (waiting at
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
