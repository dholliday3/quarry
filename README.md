<h1 align="center">Quarry</h1>

<p align="center">
  <strong>Permission-aware search for AI agents. One binary, your own database.</strong>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="docs/api.md">API</a> ·
  <a href="docs/connectors.md">Connectors</a> ·
  <a href="docs/settings.md">Settings</a> ·
  <a href="bench/README.md">Benchmarks</a> ·
  <a href="docs/upgrading.md">Upgrading</a>
</p>

Quarry gives your agents search over the company's tools (Slack, Google
Drive, GitHub, Intercom, folders, or anything that can push) and only ever
returns what the person they act for can open at the source. It is a
self-hosted alternative to the knowledge layer of
[Onyx](https://github.com/onyx-dot-app/onyx), built to be small enough to
run anywhere: one Go binary with Postgres, or one Go binary with a single
SQLite file.

Agents reach it over a REST API, MCP, or OpenComputer's memory API.

```sh
docker compose up --build    # Postgres, Quarry and sample data on http://localhost:7700
```

## Contents

- [Why Quarry](#why-quarry)
- [Features](#features)
- [Quick start](#quick-start)
- [Connecting an agent](#connecting-an-agent)
- [Connectors](#connectors)
- [How it works](#how-it-works)
- [Benchmarks](#benchmarks)
- [Configuration](#configuration)
- [Running in production](#running-in-production)
- [Development](#development)
- [License](#license)

## Why Quarry

Onyx is a full workplace assistant: chat UI, agents, a search engine, and
the services to run them (Vespa, Redis, model servers, background workers).
In our tests it used 7 to 8 GB of memory before answering a question.

Quarry is only the part an agent platform needs: syncing, permissions and
search, behind an API. On the same benchmark it used about 300 MB, searched
2 to 6 times faster, and restarted in seconds
([numbers below](#benchmarks)). You bring the chat UI and the agent; Quarry
makes sure that what the agent finds is something the user is allowed to
see.

## Features

- 🔒 **Permissions at the source.** Every document carries the ACL its
  source reports: Slack channel membership, Drive sharing, GitHub repository
  access, Intercom assignment. Searches filter inside the index, then check
  every hit again against its stored document.
- 🔎 **Hybrid search.** BM25 keyword search and vector search, merged by
  score, with filters for source, author and date and an optional boost for
  recent documents.
- 🧠 **Assisted search (opt-in).** A language model rewrites the question
  and picks the best results. It raised nDCG@10 from 0.805 to 0.852 on
  SciFact, for about a tenth of a cent and 4 seconds a search.
- 🤖 **Built for agents.** REST, MCP (`search` and `fetch` tools) and
  OpenComputer's httpMemory API. Service tokens act on behalf of a named
  person, and service and user tokens can be limited to some sources.
- 🔌 **Connectors.** Slack, Google Drive, Google Groups, GitHub, Intercom,
  local folders, and a push API for writing connectors in any language.
- 🧹 **Stays in sync.** Incremental syncs with resumable cursors, Slack's
  Events API, and scheduled prunes that remove what was deleted at the
  source and refresh permissions.
- 🪶 **Two sizes.** Postgres (ParadeDB's BM25 plus pgvector) for teams and
  scale; a single SQLite file for a person or a small team, with every
  feature. On Postgres without pg_search, keyword search falls back to
  Postgres full-text ranking, which is weaker at scale;
  `QUARRY_SEARCH_REQUIRE_BM25=true` refuses to start that way.
- ⚙️ **Safe defaults, full control.** One YAML settings file or `QUARRY_*`
  environment variables. Anything that widens access is an opt-in that
  Quarry warns about at every start.
- 🗂️ **Full text or index only.** Keep each source's full text, or only
  what search needs and read documents live from the source.

## Quick start

### With Docker Compose (Postgres)

```sh
git clone https://github.com/dholliday3/quarry && cd quarry
docker compose up --build
```

This starts ParadeDB (Postgres with pgvector and pg_search), Quarry, and a
seed script. The script indexes a sample folder and wiki, prints what four
people find for the same searches, and prints a service token for your
agent. Quarry answers on http://localhost:7700 with the admin token
`qry_local_admin_token_change_me`, which is for local trials only:

```sh
export QUARRY_ADMIN_TOKEN=qry_local_admin_token_change_me
```

Without an embedding model, Quarry searches by keywords (BM25). To find
documents by meaning too, point it at any OpenAI-compatible embeddings
endpoint:

```sh
QUARRY_EMBEDDINGS_URL=https://api.openai.com/v1 \
QUARRY_EMBEDDINGS_MODEL=text-embedding-3-small \
QUARRY_EMBEDDINGS_KEY=sk-... \
docker compose up --build
```

### With SQLite (no database server)

```sh
go build -o quarry ./cmd/quarry
export QUARRY_DATABASE_URL=sqlite:quarry.db     # a file in this folder
export QUARRY_ADMIN_TOKEN=$(openssl rand -hex 24)
export QUARRY_SOURCE_GITHUB_TOKEN=ghp_...         # read by the GitHub source below
./quarry serve
```

Or with Docker, keeping the file on a volume:

```sh
docker build -t quarry .
docker run -v quarry-data:/data -p 127.0.0.1:7700:7700 \
  -e QUARRY_DATABASE_URL=sqlite:///data/quarry.db \
  -e QUARRY_ADMIN_TOKEN=... quarry
```

The SQLite tier suits a person or a small team, up to a few hundred
thousand passages. `quarry-advise` says which tier fits a workspace, and
[docs/sqlite-tier.md](docs/sqlite-tier.md) has the design and its limits.
One process serves the file, and there is no migration between the two
tiers yet.

### Your first search

Add a source, make a token for your agent, then search as a person. The
GitHub source reads its token from the server's environment, so set
`QUARRY_SOURCE_GITHUB_TOKEN` where Quarry runs (on Compose, add it to the
`quarry` service's `environment`).

```sh
curl -s localhost:7700/v1/sources -H "Authorization: Bearer $QUARRY_ADMIN_TOKEN" \
  -d '{"kind": "github", "name": "eng-github",
       "config": {"token": "env:QUARRY_SOURCE_GITHUB_TOKEN", "owner": "acme"}}'

SERVICE_TOKEN=$(curl -s localhost:7700/v1/tokens -H "Authorization: Bearer $QUARRY_ADMIN_TOKEN" \
  -d '{"kind": "service", "label": "my-agent"}' | jq -r .token)

curl -s localhost:7700/v1/search -H "Authorization: Bearer $SERVICE_TOKEN" \
  -H "X-Quarry-Principal: ivan@acme.com" \
  -d '{"query": "how do we roll back a bad deploy?", "limit": 5}'
```

Put secrets in a source config as references: `env:QUARRY_SOURCE_*` for
an environment variable on the server, or `secret:NAME` for a secret stored
encrypted in Quarry (`PUT /v1/secrets/NAME`, with `QUARRY_MASTER_KEY` set).
A credential written into the config itself is refused.

## Connecting an agent

**MCP.** Quarry serves MCP over streamable HTTP at `/mcp`, with two
read-only tools: `search`, and `fetch` for a whole document. For example,
in Claude Code:

```sh
claude mcp add --transport http quarry http://localhost:7700/mcp \
  --header "Authorization: Bearer $SERVICE_TOKEN" \
  --header "X-Quarry-Principal: ivan@acme.com"
```

**eve.** One connection file, `agent/connections/quarry.ts`, gives an eve
agent the same two tools, each turn searching as its own person:
[docs/eve.md](docs/eve.md).

**REST.** `POST /v1/search` and `GET /v1/documents/{id}`; the full
reference, every route and token kind, is in [docs/api.md](docs/api.md).

**OpenComputer.** `POST /oc/memory` implements httpMemory v1 (`recall` and
tools), with memory partitions bound to people
(`PUT /v1/partitions/{partition}`).

Token kinds decide who a search runs as:

| Kind | Searches as |
| --- | --- |
| `service` | The person named in `X-Quarry-Principal`; public documents only without it. For agent platforms. |
| `user` | Its own person only. |
| `admin` | Like `service`; also manages its tenant: sources, tokens, secrets, principals, partitions. |
| `connector` | Searches nothing; pushes events to one push source. |

## Connectors

| Connector | What it indexes | Permissions from | Deleted content removed |
| --- | --- | --- | --- |
| Slack | Channels the bot is in (private ones with `include_private`), with threads | Channel membership (guests excluded from public channels) | Within the 7-day lookback on each sync, near-instant with the Events API webhook; older threads at the weekly prune |
| Google Drive | My Drive and shared drives | File sharing, refreshed on every prune | Changes feed; full prune daily |
| Google Groups | Workspace groups, nested groups flattened | Directory membership | Every run |
| GitHub | Issues and pull requests with comments | Repository visibility and collaborators | Full prune every 6 hours |
| Intercom | Conversations and Help Center articles | Assigned team and teammate (or the whole workspace, opt-in) | Full prune daily |
| Files | A folder on the server | `.quarry-acl` files | Every run |
| Push | Anything you send | Whatever you map | Whatever you send |

Prune intervals are settings (`prune_hours`). The push API lets you write a
connector in any language; [examples/push-connector](examples/push-connector)
is one in Python, and a conformance suite checks built-in connectors
against the contract. See [docs/connectors.md](docs/connectors.md) for each
connector's config and for writing your own.

## How it works

```
 Slack  Drive  GitHub  Intercom  Files  Push API
   └──────┴──────┴───────┴────────┴───────┘
                   │  events: upsert, delete, retain, ACL, group members
                   ▼
            ┌─────────────┐   lease per source, cursor saved per batch
            │ sync runner │
            └──────┬──────┘
                   ▼
            ┌─────────────┐   chunk, embed, write text + ACL + vectors
            │   engine    │   in one transaction
            └──────┬──────┘
                   ▼
  ┌────────────────────────────────────┐
  │ Postgres: pg_search BM25, pgvector │
  │   or SQLite: FTS5 BM25, vectors    │
  └────────────────┬───────────────────┘
                   ▼
        REST · MCP · /oc/memory   ← search as a person
```

1. **Sync.** A connector returns batches of events. The sync runner takes
   the source's lease in the database, applies each batch, and saves the
   cursor after it, so a run that stops resumes where it left off and two
   servers never sync one source at once; writes from a run that lost its
   lease are refused.
2. **Index.** Documents are chunked into passages, embedded, and written
   with their ACL in one transaction. Every passage carries its document's
   title, so a passage deep in a long document still matches a question
   about that document. Unchanged documents are skipped, and a
   permissions-only change is applied without re-embedding.
3. **Search.** The person is expanded to the tokens they hold (`public`,
   `user:`, `domain:`, and the groups sources report). Keyword and vector
   searches run with that filter inside the index, and their scores are
   merged. Every hit is then checked against its stored document, so a
   search that races a delete or a permission change never shows something
   a person has lost access to.

## Benchmarks

Measured on one Mac with the same `text-embedding-3-small` vectors for
both systems, on SciFact (a BEIR dataset) and Quarry's synthetic company
corpus. The Onyx columns, memory and restart times were measured by hand
outside this repository; [bench/README.md](bench/README.md) covers Quarry's
own quality and latency runs, which run locally, not in CI.

**Against Onyx** (Quarry before score merging, December 14):

| | Onyx | Quarry on Postgres | Quarry on SQLite |
| --- | --- | --- | --- |
| SciFact nDCG@10 | 0.758 | 0.744 | 0.739 |
| Synthetic nDCG@10 | 0.781 | 0.723 | 0.744 |
| Search p95, without embedding | 129–139 ms | 39–55 ms | 21–24 ms |
| Memory | 7.3–8.1 GB | 315–358 MB | 265–284 MB |
| Restart | 46–50 s | 3–5 s | 1–2 s |

Onyx's quality lead came from merging keyword and vector results by score
rather than by rank. Applying that merge to Quarry's own result lists gave
0.758 on SciFact and 0.784 on the synthetic corpus, and it is now Quarry's
default.

**Assisted search** (100 queries per dataset, `claude-haiku-5.5`):

| nDCG@10 | Plain hybrid | Assisted |
| --- | --- | --- |
| SciFact, Postgres | 0.805 | 0.852 |
| SciFact, SQLite | 0.799 | 0.849 |
| Synthetic, Postgres | 0.878 | 0.941 |
| Synthetic, SQLite | 0.871 | 0.918 |

Assisted searches took 3.6 to 4.8 seconds at the median and about 7,000
tokens, roughly $0.001 each. Leave it off for agents that search in a
loop; turn it on for one-off questions where precision matters.

On the synthetic corpus, the benchmark also takes 100 sampled queries and
searches each, in every plain mode, as the asker, a contractor, someone
outside the answer's group and a random person, checking every result
against who may open it. No run has had a leak. SciFact has no permissions
to check, and assisted mode isn't checked separately (it picks from the
same filtered results).

## Configuration

Quarry runs with safe, opinionated defaults; `QUARRY_DATABASE_URL` is the
only setting it needs. Every setting can be set in a YAML file
(`QUARRY_CONFIG=/path/quarry.yaml` or `quarry serve --config ...`) or with
a `QUARRY_*` environment variable, which overrides the file.

| Variable | File key | |
| --- | --- | --- |
| `QUARRY_DATABASE_URL` | `database.url` | Postgres with pgvector, or `sqlite:///absolute/path.db`. |
| `QUARRY_ADMIN_TOKEN` | `auth.admin_token` | Imported as an admin token at start (24+ characters). |
| `QUARRY_MASTER_KEY` | `auth.master_key` | 64 hex characters; enables stored secrets. |
| `QUARRY_EMBEDDINGS_URL`, `_MODEL`, `_KEY` | `embeddings.*` | Any OpenAI-compatible embeddings endpoint. |
| `QUARRY_ASSIST_URL`, `_MODEL`, `_KEY` | `assist.*` | Any OpenAI-compatible chat endpoint, for assisted search. |
| `QUARRY_FILES_ROOT` | `connectors.files.root` | Folder that `files` sources must live under; unset disables them. |

[`quarry.example.yaml`](quarry.example.yaml) lists every setting at its
default, [docs/settings.md](docs/settings.md) says what each one does, and
`quarry settings` prints the settings in force with secrets hidden. A
misspelt key stops the server with a message naming it, so a typo can't
leave a wider default in force.

## Running in production

- **TLS.** Quarry speaks plain HTTP. Beyond one machine, put a reverse
  proxy or load balancer with TLS in front of it.
- **Admin token.** Use a long random value. Rotating it means setting a new
  value and restarting every server on the same database; see
  [Admin token](docs/upgrading.md#admin-token).
- **Health.** `/healthz` for liveness, `/readyz` for readiness (it checks
  the database). `quarry healthcheck` is the Docker image's
  `HEALTHCHECK`.
- **Status.** `GET /v1/status` shows each source's state, lag, last error
  and last prune; `GET /v1/search-log` shows recent searches when
  `search.log_days` is set.
- **Shutdown.** On SIGTERM the server stops syncs (each releases its lease
  and records its run), gives requests under way 5 seconds to finish, and
  writes the search log before closing the database.
- **Upgrading.** The server migrates its database on start. Read
  [docs/upgrading.md](docs/upgrading.md) for defaults that changed.

Commands: `quarry serve`, `quarry token create -kind ... [-expires 90d]`, `quarry
settings` (also `quarry config show`), `quarry healthcheck` (exit 0 if the
server on `server.addr` is ready), `quarry version` (also `--version`,
`-v`). `serve`, `token create` and `settings` take `--config <file>`.

## Development

```sh
export QUARRY_TEST_DATABASE_URL=postgres://...   # Postgres with pgvector, ideally ParadeDB
go test ./...
```

Database tests skip without `QUARRY_TEST_DATABASE_URL` (and fail in CI,
which runs them against both plain pgvector and ParadeDB).

| Package | |
| --- | --- |
| `model`, `acl` | Records and permission tokens. |
| `store`, `sqlite` | Postgres records and sync leases; the SQLite tier in one file. |
| `search`, `search/postgres` | The search index interface and the Postgres index. |
| `engine`, `assist` | Applying events, search, fetch, assisted search. |
| `connector`, `connectors/*` | The connector contract, its conformance check, the built-in connectors. |
| `syncer`, `secrets` | The sync runner; encrypted secrets and config references. |
| `api` | REST, MCP, httpMemory, webhooks, auth. |
| `parse`, `chunk`, `embed`, `rerank` | Text extraction, chunking, embeddings, optional reranking. |
| `config` | Settings, defaults and their validation. |
| `bench`, `cmd/quarry-bench` | The quality and speed benchmark. |
| `cmd/quarry`, `cmd/quarry-advise` | The server, and the tool that recommends a tier. |

Contributions are welcome: open an issue first for anything large. New
connectors should pass the conformance suite
(`connector/conformance`) and refuse config keys they don't read.

The GitHub connector follows the shape of Onyx's MIT-licensed connector
(Copyright (c) 2023-present DanswerAI, Inc.); the permission handling is
Quarry's own. A first version in Rust is kept under `reference/rust` for
comparison, with a review of it in `reference/review-2026-12-13.md`.

### Releasing

A release is a version tag on `main` plus a GitHub release with generated
notes. Start it by hand: Actions > release > Run workflow, or

```sh
gh workflow run release.yml -R dholliday3/quarry -f version=v1.2.3              # trial
gh workflow run release.yml -R dholliday3/quarry -f version=v1.2.3 -f trial=false
```

It refuses a version that isn't `vX.Y.Z` or already has a tag, runs every CI
check, and writes the notes to the run's summary. A trial stops there, and is
the default. With `trial=false` it then creates the tag and the release on the
commit it checked. If `main` moves during the run it creates nothing: start it
again. A release needs Daniel's yes for that version; a trial doesn't.

## License

MIT. See [LICENSE](LICENSE). The GitHub connector follows Onyx's
MIT-licensed one, and [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)
carries Onyx's notice.
