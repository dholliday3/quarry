# API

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
| `POST /v1/search` | `{query, limit, mode: hybrid\|keyword\|vector, sources, updated_after, updated_before, authors, recency_boost, assist}`. By default the query is up to 4 KB, `sources` and `authors` up to 50 values each, the body up to 64 KB (the same limits apply to the MCP and memory search tool; see `limits.*` in [settings](settings.md)). Sources by id, name or kind (`slack`); dates as RFC 3339 or `2026-12-01`; `recency_boost` 0 (default) to 1 ranks newer documents higher. `assist: true` asks the configured language model to rephrase the question and pick the results; the response then carries `assist` with the model, milliseconds, model calls and tokens, and returns at most 20 documents (`assist.max_candidates`). If a model step fails or runs out of time, it returns plain results and names the step in `assist.error`. Not offered on `/oc/memory`, whose deadline is too short. |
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

## Content modes

Each source keeps full text (`full`, the default) or only what search needs
(`index_only`): passages, embeddings, ACLs and metadata. For index-only
sources, fetching a document reads it live from the source with its current
permissions.
