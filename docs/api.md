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

A token works until it is revoked, or until `expires_at` when it was made
with one: a date (the start of that day, UTC), an RFC 3339 time or a number
of days (`90d`), given to
`POST /v1/tokens` or `quarry token create -expires`. After that it gets 401
with the code `token_expired`. It stays in the list of tokens, with its
date; make a new one in its place.

| Route | |
| --- | --- |
| `GET /healthz`, `GET /readyz` | Liveness (the process answers) and readiness (it also reaches its database within 2 seconds; 503 otherwise, and while shutting down). No token. |
| `POST /v1/search` | `{query, limit, mode: hybrid\|keyword\|vector, sources, updated_after, updated_before, authors, recency_boost, assist}`. By default the query is up to 4 KB, `sources` and `authors` up to 50 values each, the body up to 64 KB (the same limits apply to the MCP and memory search tool; see `limits.*` in [settings](settings.md)). Sources by id, name or kind (`slack`); dates as RFC 3339 or `2026-12-01`; `recency_boost` 0 (default) to 1 ranks newer documents higher. Answers `{results}`, best first; see [Results](#results). `assist: true` asks the configured language model to rephrase the question and pick the results; the response then carries `assist` with the model, milliseconds, model calls and tokens, and returns at most 20 documents (`assist.max_candidates`). If a model step fails or runs out of time, it returns plain results and names the step in `assist.error`. Not offered on `/oc/memory`, whose deadline is too short. |
| `GET /v1/documents/{id}?offset=&limit=` | The document with its full text, if the person may see it, and the text's `size` in bytes. With `limit`, at most that many bytes from `offset` (0 by default), ending at a line, word or character; `next_offset` is where the rest starts, and is left out at the end. If `size` or `updated_at` differs between two parts, the document changed in between: start again. |
| `POST /v1/lookup` | Admin and service tokens only (it answers with ACLs, which a reader is never shown). `{uris}`, 1 to 100: each document's ACL and version as one person sees it, for checking that what an agent remembers is still current and still theirs to read. The person is the one `X-Quarry-Principal` names (public documents only without one), and the token's source scope applies. Answers `{documents}`, one entry per uri in the order asked, with `uri` echoed: `{uri, found: true, acl, version, updated_at}`, or `{uri, found: false}` when no document matches or the person may not read one, which look the same. A uri matches a document's `url`, else its `id`: the uri's state is the first document, by id, whose url it is, else the one whose id it is, of those in the token's scope that the person may read (`GET /v1/changes` uses the same rule without the person; see there). A uri may be up to 64 KiB (a url has no length limit of its own; the body may be up to 16 MiB, or the server's `max_body_bytes` if larger, so 100 such uris fit); an empty uri or a longer one is answered `found: false` in its place, so a document whose url is longer than 64 KiB is named by the change log but not found here. No uris, more than 100, or values that are not strings are a 400. `version` changes when what readers see changes (title, text, url, author, update time) or the ACL does, and not when the document is only indexed anew (a new embedding model or passage format). A document stored before an upgrade gave documents a version digest has a version made from its ACL alone until its source next writes it: with new content, its version changes and the change is logged; an index-only source's document crawled again with nothing new (as after an upgrade that rebuilds its passages) gets its digest too, so its version here changes once with no entry in the change log, since Quarry keeps no text of it to compare (an entry is logged when its title, url, author or update time changed). `updated_at` (Unix seconds, the source's update time) is left out when the source gives none. |
| `GET /v1/changes?cursor=&limit=` | Admin and service tokens only; acts for nobody (`X-Quarry-Principal` is not read), within the token's source scope. Uris whose documents were written, given a new ACL, or removed (deleted, pruned, their source deleted), oldest first: `{changes: [{uri, version, updated_at} or {uri, removed: true, updated_at}], cursor, more}`. An entry says that the uri changed; it is answered with the uri's state when it is read, not when the change was made, by the rule `POST /v1/lookup` uses: the first document, by id, whose url is the uri, else the one whose id it is, of the documents in the token's scope (a document of a source outside it never shows, even when it shares the uri). `version` is that document's, and `removed: true` means no such document has the uri now. Lookup also keeps to what its person may read, which the log has no person for: where the first document is one the person may not read, lookup answers from the next one, and the two differ. So a page names each uri once, and an entry read late may show a later state than its own (that later change has its own entry further on, with the same answer). `uri` is the document's `url`, or its id without one. A new url is a change of both uris: the old one is removed unless another document has it (or it was the document's id, under which lookup still finds it). `updated_at` is when Quarry recorded the uri's change (the later of the entry's own time and the answering document's last change under the uri, rounded up to the next second). It is when Quarry wrote the entry, which can be before the transaction holding it committed, so a client should compare versions, not times, to tell whether what it holds is current. `limit` 1 to 500, 500 by default. Without `cursor`, from the oldest change kept (`changes.keep_days`, 30 days by default); pass the `cursor` returned to read on. It is opaque and always returned, the same one when nothing is new (a scoped token's cursor also moves past other sources' entries); `more: true` means another page is ready now. A cursor the log can no longer read on from is answered 410 with error code `cursor_expired`: one from before entries since deleted (`changes.keep_days`); one of another log (the log started over: on Postgres when a start finds the database restored or moved, as a dump restored into another cluster or database, a point-in-time recovery, or a failover to a standby on a new timeline); one past the end of the log or whose place in it now holds another entry (an older copy of the database or SQLite file restored over it); or one from a build before this route was released. On 410 a client must drop its cursor, read again from the start (no cursor), and check what it relies on with `POST /v1/lookup`, since changes in between may be gone. A malformed cursor is a 400. On Postgres a change shows once every write transaction older than it has ended, on the whole server (other databases' included), so a long-running or idle-in-transaction writer holds the log back until it ends, but never makes a reader miss an entry. |
| `GET /v1/me/acl` | The ACL tokens the person holds, sorted: `public`, `user:`, `domain:` and their groups, the list searches filter with (`public` alone for nobody). Admin, service and user tokens, as for searches. A token limited to some sources is shown the person's groups that at least one document in those sources is shared with, whichever source set the group's members (often an identity source outside the scope, as `google_groups` is for Drive's documents): the groups its searches and lookups grant access through. |
| `GET, POST /v1/sources`, `DELETE /v1/sources/{id}`, `POST /v1/sources/{id}/sync` | Sources. A service or user token lists only the sources in its scope holding a document its person may read (see `access.list_all_sources`). Admins also see each source's config, documents, sync state and prunes (`last_prune_at`, `last_prune_error`). |
| `PATCH /v1/sources/{id}` | `{name, config}`, either or both: rename a source, or replace its config whole. A config is checked as strictly as a new source's (unknown keys refused, secrets only as `secret:` or `env:` references). A credential that an older build stored as written shows as `"[hidden]"`; sent back so, it stays as it is. A changed config starts the source over: its cursor is cleared, a run under way is stopped, and a new run reads everything again, so a permission change reaches every document as it is read again. Push sources keep no cursor; their config change applies at once: group members a push source wrote in a namespace it may no longer define (one dropped from `group_namespaces`, or the one named like it after a rename) are removed, and a push under way gets 409 and is sent again under the new config. Content mode and kind cannot change. |
| `POST /v1/sources/{id}/documents` | Push events to a push source. |
| `GET /v1/status` | Each source's state (ok, syncing, failing, stale, never), lag, documents, last error and last run, and when it last pruned in full (`last_prune_at`) with what its last prune could not list (`last_prune_error`); the search index; the last day's searches. |
| `GET /v1/sources/{id}/runs?limit=` | A source's last sync runs, newest first: 20 by default, `limit` up to 50 (the most kept). |
| `GET /v1/search-log?since=&limit=` | Recent searches: who, what, filters, results, time taken. |
| `GET, POST /v1/tokens`, `DELETE /v1/tokens/{id}` | Tokens. `POST` takes `{kind, principal, source_id, sources, label, expires_at}` and shows the token's secret once. |
| `GET /v1/secrets`, `PUT, DELETE /v1/secrets/{name}` | Encrypted secrets for source configs (`secret:NAME`). |
| `PUT /v1/principals/{email}`, `PUT /v1/partitions/{partition}` | Names; memory partition to person bindings. |
| `POST /v1/webhooks/slack/{source_id}` | Slack Events API, signature checked. An unknown source, or one without a usable signing secret, gets the same 401 as a bad signature. |
| `POST /mcp` | MCP (streamable HTTP): tools `search` and `fetch`. Both answer in text alone, with no structured content, which would send everything twice. `search` says when there is no good match and shows a weak one's first 300 bytes; `fetch` returns up to 40,000 bytes of text (`limit`, up to 200,000) and says with which `offset` to read on. |
| `POST /oc/memory` | OpenComputer httpMemory v1: `recall` and tools. `recall` searches the first 4 KB of the input text, cut at a character boundary, rather than refusing a longer message; the memory search tool refuses a query over 4 KB, as `/v1/search` does. `fetch` cuts a long document to fit the 64 KB a memory answer may have; `next_offset` in the result is the `offset` to read on from. |

## Results

Each result has the document's `id`, `title`, `url`, `source` (its source's
name), `source_kind`, `source_id`, `author`, `updated_at` and its best
`passages`, and says how good a match it is:

| Field | |
| --- | --- |
| `score` | Only orders the results of one search. In `hybrid` and `keyword` mode it is a rank, so the best result of a hopeless search scores as high as that of a good one. |
| `similarity` | Cosine similarity of the query and the nearest passage shown, when the server has an embedding model and the search used it. What counts as high differs between models. |
| `weak` | `true` when the document probably does not answer the query: no passage is much more similar to it than unrelated text is, or, in a keyword search, two thirds of its words are missing. Left out otherwise. |
| `missing_words` | The query's words found neither in the title nor in the passages shown. The rest of the document may have them. |

In an assisted search, `similarity` and `weak` are about the wording that
found the document, which may be a rewrite; `missing_words` are always about
the question as asked.

**Nothing found.** When every result is `weak`, or there is none, treat the
question as unanswered. With an embedding model, a search with no good match
also leaves out documents no nearer than unrelated text
(`search.min_similarity` in [settings](settings.md) says how). A keyword
search returns every document that shares a word, so there `weak` and
`missing_words` are the only signs. Neither can tell that a document on the
right subject lacks the answer.

**Languages.** Keyword search brings together the forms of English words
(refund, refunds). Words of other languages match as they are written.
Japanese, Chinese, Thai, Lao, Khmer, Burmese and Korean text is matched by
pairs of characters, so words are found inside a sentence; there is no
dictionary, so a pair that spans two words can match too. For meaning across
languages, use a multilingual embedding model.

**Order.** The order does not depend on `limit`: a smaller limit returns the
start of what a larger one does, unless a reranker is set, which reads more
passages for limits above 16. Of several versions of one text (nearly the
same passages, or much the same ones under titles like "Refund policy 2020"
and "Refund policy"), the one updated last comes first, unless an older one
is the better match: more similar to the query, or with a word of it that the
newer one lacks, such as the year.

## Content modes

Each source keeps full text (`full`, the default) or only what search needs
(`index_only`): passages, embeddings, ACLs and metadata. For index-only
sources, fetching a document reads it live from the source with its current
permissions.
