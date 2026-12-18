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
| `POST /v1/lookup` | Admin and service tokens only (it answers with ACLs, which a reader is never shown). `{uris}`, 1 to 100: each document's ACL and version as one person sees it, for checking that what an agent remembers is still current and still theirs to read. The person is the one `X-Quarry-Principal` names (public documents only without one), and the token's source scope applies. Answers `{documents}`, one entry per uri in the order asked, with `uri` echoed: `{uri, found: true, acl, version, updated_at}`, or `{uri, found: false}` when no document matches or the person may not read one, which look the same. An empty uri or one over 4 KB is answered `found: false` in its place; no uris, more than 100, or values that are not strings are a 400. A uri matches a document's `url`, else its `id`; of several, the first by id the person may read. `version` changes when what readers see changes (title, text, url, author, update time) or the ACL does, and not when the document is only indexed anew (a new embedding model or passage format). A document stored before an upgrade gave documents a version digest has a version made from its ACL alone until its source next writes new content to it, which changes its version once (and is logged). `updated_at` (Unix seconds, the source's update time) is left out when the source gives none. |
| `GET /v1/changes?cursor=&limit=` | Admin and service tokens only; acts for nobody (`X-Quarry-Principal` is not read), within the token's source scope. Documents written, given a new ACL, or removed (deleted, pruned, their source deleted), oldest first: `{changes: [{uri, version, updated_at} or {uri, removed: true, updated_at}], cursor, more}`. An entry says that the uri changed; it is answered with the document's state when it is read, not when the change was made: its current `version`, or `removed` when the document is gone or now has another url. So a page names each uri once, and an entry read late may show a later state than its own (that later change has its own entry further on, with the same answer). `uri` is the document's `url`, or its id without one; a new url is the old uri removed and the new one changed. `updated_at` is when Quarry last recorded a change to the document under that uri, the time of the state reported, rounded up to the next second. `limit` 1 to 500, 500 by default. Without `cursor`, from the oldest change kept (`changes.keep_days`, 30 days by default); pass the `cursor` returned to read on. It is opaque and always returned, the same one when nothing is new; `more: true` means another page is ready now. A cursor the log can no longer read on from is answered 410 with error code `cursor_expired`: one from before entries since deleted (`changes.keep_days`), one of another database's log (the database was restored, or its log started over, as when a Postgres dump is restored into another cluster), or one from a build before this route was released. Start again without a cursor, and check what you hold with `POST /v1/lookup`, since changes in between may be gone. A malformed cursor is a 400. On Postgres a change shows once every write transaction older than it has ended, on the whole server (other databases' included), so a long-running or idle-in-transaction writer holds the log back until it ends, but never makes a reader miss an entry. |
| `GET /v1/me/acl` | The ACL tokens the person holds, sorted: `public`, `user:`, `domain:` and their groups, the list searches filter with (`public` alone for nobody). Admin, service and user tokens, as for searches. A token limited to some sources is shown only the groups those sources say the person is in. |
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
