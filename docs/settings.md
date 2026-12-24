# Settings

Quarry works out of the box with safe defaults; every setting below can be
changed, from a settings file, from the environment, or both.

- **Built-in defaults** apply when nothing else is set.
- **The settings file** (YAML) overrides them. Quarry reads it from the path
  in `QUARRY_CONFIG`, or from `--config <path>` on `quarry serve`,
  `quarry token create` and `quarry settings`. No file is fine.
  [`quarry.example.yaml`](../quarry.example.yaml) lists every setting at
  its default, commented out.
- **`QUARRY_*` environment variables** override the file. Each setting has
  one; they are how Quarry was configured before the file existed, and
  they keep working the same way. A variable set to an empty value (or
  only spaces) counts as unset, as it always has: it does not clear the
  file's value, which stands, nor the default. To clear a value the file
  sets, change the file.
- **A source's own config** overrides the global setting, for the few
  settings a source can also set (see [Connectors](#connectors)).

`quarry settings` (also `quarry config show`) prints the setting in force
for each key and where it came from (default, file or env), with secrets
hidden.

## Mistakes stop the server

A key in the settings file that Quarry does not know, such as a misspelt
one, stops the server at start with a message naming the key and its line:
a typo would otherwise leave the default in force, and for some settings
that is the wider one. So does a value of the wrong type (`workers: many`).
A `QUARRY_*` variable that is not a setting only logs a warning, because
the environment is shared with other software; check the spelling if you
see one.

Times have upper bounds too, far past any sensible value, so a huge number
cannot overflow into a negative time: timeouts (`*_timeout_secs`) and
`server.shutdown_grace_secs` at most 86400 (a day); cache and reader times
(`*_ttl_secs`) and `sync.interval_secs` at most 315360000 (10 years);
`search.log_days` and `changes.keep_days` at most 3650; `prune_hours` and `reconcile_hours` at
most 8760 (a year).
A setting outside its bounds stops the server with a message naming it.
A file containing more than one YAML document (a `---` line between two)
is refused too, as the second would be ignored. A file that is not valid
YAML is reported by line only: the parser's own message can quote a value,
which might be a secret.

## Secrets

The admin token, the master key and the embeddings, assist and rerank keys
are secrets, as is a password inside `database.url`. They may go in the
settings file, but the environment (or your platform's secret store feeding
it) is the better place. If the file holds a secret, keep it private
(`chmod 600`): Quarry warns at start when a file holding secrets can be
read by other users. `quarry settings` never prints a secret.

## Security opt-ins

Settings marked **opt-in** in the tables below are safe by default.
Loosening one widens what someone can read or reach, so it is something
you choose on purpose: Quarry then logs a warning at every start naming the
setting.

## Upgrading

Three defaults moved to the safe side; the
[upgrading notes](upgrading.md) say what an existing install
notices and how to keep the old behaviour: files sources need an `acl`,
Intercom conversations default to `assigned`, and service and user tokens
list only sources they can read in.

## server

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `server.addr` | `QUARRY_ADDR` | `127.0.0.1:7700` | Listen address. The Docker image sets `QUARRY_ADDR=0.0.0.0:7700`, and the variable wins over `server.addr` in a settings file: in the image, change the address with `QUARRY_ADDR`, or set it empty (`QUARRY_ADDR=`) to let the file decide. | |
| `server.tenant` | `QUARRY_TENANT` | `default` | The tenant the admin token, the CLI and webhooks act in. | |
| `server.log_level` | `QUARRY_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error`. Logs are JSON on stderr. | |
| `server.shutdown_grace_secs` | `QUARRY_SHUTDOWN_GRACE_SECS` | `5` | On SIGTERM, how long requests under way may take to finish before they are cancelled. The default leaves room for the rest of shutdown within Docker's 10 second stop timeout; raise both together. | |

## database

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `database.url` | `QUARRY_DATABASE_URL` | (none) | Required. Postgres with pgvector, or a SQLite file: `sqlite:///absolute/path.db` or `sqlite:relative/path.db`. A password in it is a secret. | |
| `database.pool_size` | `QUARRY_DATABASE_POOL_SIZE` | `10` | Postgres connections (0 for the driver's default, at most 10000), besides one that marks the server as alive while it syncs or takes pushes. On SQLite, connections serving searches; unset there means the CPU count, at most 4 (writes always use one). | |

## auth

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `auth.admin_token` | `QUARRY_ADMIN_TOKEN` | (none) | Secret. Imported as an admin token when the server starts (24+ characters); changing it revokes the previous one. Every server on one database must share the value. See [Admin token](upgrading.md#admin-token). | |
| `auth.master_key` | `QUARRY_MASTER_KEY` | (none) | Secret. 64 hex characters; enables stored secrets (`secret:NAME` in source configs). | |

## embeddings

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `embeddings.url` | `QUARRY_EMBEDDINGS_URL` | (none) | Any OpenAI-compatible embeddings endpoint (OpenAI, Text Embeddings Inference, Ollama, vLLM). Set with `embeddings.model`, or neither for keyword search alone: `hybrid` searches then use keywords only, and just a search that asks for `vector` uses the offline hashing embedder, which matches shared words. A passage the model refuses (400, 413 or 422, such as one over its token limit) is stored without a vector: keyword search finds it, vector search does not, and a warning names the document. | |
| `embeddings.model` | `QUARRY_EMBEDDINGS_MODEL` | (none) | The model name. Changing model rebuilds every passage's vector on the next start, as does the same name giving vectors of another size. While running, a push or sync whose vectors are of another size than the model's query vectors fails. | |
| `embeddings.key` | `QUARRY_EMBEDDINGS_KEY` | (none) | Secret. The endpoint's API key, if it needs one. | |
| `embeddings.query_prefix` | `QUARRY_EMBEDDINGS_QUERY_PREFIX` | (none) | Put before each query, for models that expect one. | |
| `embeddings.passage_prefix` | `QUARRY_EMBEDDINGS_PASSAGE_PREFIX` | (none) | Put before each passage, for models that expect one. | |
| `embeddings.concurrency` | `QUARRY_EMBEDDINGS_CONCURRENCY` | `4` | Embedding requests in flight per batch being indexed, so up to this times `sync.workers` at once. Short documents are gathered until they fill that many requests of 64 passages (at most 16). Raise it for a hosted API with high rate limits; set 1 for a small local model. | |
| `embeddings.query_timeout_secs` | `QUARRY_EMBEDDINGS_QUERY_TIMEOUT_SECS` | `5` | How long a hybrid search waits for its query's embedding before it answers with keyword results alone (at least 1). It never waits past half the time its request has left. 5 is half the memory API's 10 second limit. A `vector` search waits as long as its request may. | |
| `embeddings.query_cache_size` | `QUARRY_QUERY_CACHE_SIZE` | `2000` | Query embeddings kept in memory, so a repeated search skips the model. 0 turns the cache off. | |
| `embeddings.query_cache_ttl_secs` | `QUARRY_QUERY_CACHE_TTL_SECS` | `3600` | How long a cached query embedding is kept; 0 keeps entries until they are pushed out. | |
| `embeddings.hash_dims` | `QUARRY_HASH_DIMS` | `256` | Vector size of the offline hashing embedder (1 or more), used for `vector` searches when no model is set. | |

## search

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `search.fusion` | `QUARRY_FUSION` | `score` | How hybrid search merges keyword and vector results: `score` scales each list's scores to 0..1 and adds them, the vector list weighted by `hybrid_alpha` (Onyx's method); `rrf` uses rank positions only. | |
| `search.hybrid_alpha` | `QUARRY_HYBRID_ALPHA` | `0.5` | The vector list's weight in score fusion, above 0 and at most 1. | |
| `search.min_similarity` | `QUARRY_MIN_SIMILARITY` | `0` | Drop vector matches less similar than this (0 up to 1). Best left unset: what is noise differs from model to model, so at start Quarry embeds 24 short questions and passages about unrelated things and measures it. A search with no good match then leaves out documents no more similar than unrelated text, unless they hold every word of the query. Set, 0 included, this number replaces that: nothing else is left out, and weak matches are still marked `weak` ([API](api.md)). Unset with the hashing embedder, 0.15 applies. | |
| `search.require_bm25` | `QUARRY_SEARCH_REQUIRE_BM25` | `false` | Refuse to start without pg_search (Postgres; SQLite always ranks with BM25). | |
| `search.default_limit` | `QUARRY_SEARCH_DEFAULT_LIMIT` | `10` | Documents a search returns when it does not ask for a number. | |
| `search.max_limit` | `QUARRY_SEARCH_MAX_LIMIT` | `50` | The most documents one search may return (at most 200). A larger page costs more index work and stored-document checks per search. | |
| `search.passages_per_document` | `QUARRY_SEARCH_PASSAGES_PER_DOCUMENT` | `2` | Matching passages shown per document in results (1 to 10). | |
| `search.log_days` | `QUARRY_SEARCH_LOG_DAYS` | `0` | Keep a log of searches (query up to 1,000 bytes, who, filters, results, time) this many days. 0 keeps none and deletes any kept before. | |

## changes

Quarry logs every document written, given new permissions or removed, for
`GET /v1/changes` ([API](api.md)).

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `changes.keep_days` | `QUARRY_CHANGES_KEEP_DAYS` | `30` | Days each entry of the change log is kept (1 to 3650); older ones are deleted every hour. A client that polls less often than this misses what fell out in between: its cursor, from before entries deleted since, is answered 410 `cursor_expired`, and it should start again without one and check what it holds. | |

## assist

LLM-assisted search: off unless a search asks for it with `assist: true`
and a model is set. The model sees only the question and the passages the
person asking may read.

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `assist.url` | `QUARRY_ASSIST_URL` | (none) | A chat model's endpoint (any OpenAI-compatible one, such as your gateway). Set with `assist.model`, or neither. | |
| `assist.model` | `QUARRY_ASSIST_MODEL` | (none) | The chat model's name. | |
| `assist.key` | `QUARRY_ASSIST_KEY` | (none) | Secret. The endpoint's API key, if it needs one. | |
| `assist.concurrency` | `QUARRY_ASSIST_CONCURRENCY` | `4` | Assisted searches running at once; past it a search waits, then gets 429. | |
| `assist.requests_per_minute` | `QUARRY_ASSIST_REQUESTS_PER_MINUTE` | `0` | Assisted searches each token may make a minute, on this server, apart from `limits.requests_per_minute`; past it a search gets 429 with `Retry-After`. 0 is no limit. Each costs model tokens, so this caps what one agent can spend. | |
| `assist.rewrite_timeout_secs` | `QUARRY_ASSIST_REWRITE_TIMEOUT_SECS` | `8` | Time allowed for the first model call, which rephrases the question. Past it the search goes on with the question as asked. | |
| `assist.pick_timeout_secs` | `QUARRY_ASSIST_PICK_TIMEOUT_SECS` | `20` | Time allowed for the second model call, which picks the results. Past it the plain results are returned. Both calls also end in time for the request's own 30 second deadline. | |
| `assist.max_candidates` | `QUARRY_ASSIST_MAX_CANDIDATES` | `20` | Documents the model is shown to pick from (1 to 50), so also the most an assisted search returns. More costs more tokens and time. | |

## rerank

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `rerank.provider` | `QUARRY_RERANK_PROVIDER` | (none) | `cohere`, `voyage` or `jina`, or any name with `rerank.url` set to a compatible endpoint. Unset, results are not reranked. | |
| `rerank.key` | `QUARRY_RERANK_KEY` | (none) | Secret. The provider's API key. | |
| `rerank.model` | `QUARRY_RERANK_MODEL` | (none) | Overrides the provider's default model. | |
| `rerank.url` | `QUARRY_RERANK_URL` | (none) | Overrides the provider's endpoint. | |
| `rerank.timeout_secs` | `QUARRY_RERANK_TIMEOUT_SECS` | `20` | Time allowed for one rerank call. | |

## sync

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `sync.interval_secs` | `QUARRY_SYNC_INTERVAL_SECS` | `900` | Seconds between scheduled runs of each source (1 or more; scheduled syncs cannot be turned off). | |
| `sync.workers` | `QUARRY_SYNC_WORKERS` | `2` | Sources syncing at once on this server. 0 means the default, 2, as it always has; syncing cannot be turned off this way. | |

## limits

These bound the work one request can ask for.

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `limits.requests_per_minute` | `QUARRY_REQUESTS_PER_MINUTE` | `0` | Requests each token may make a minute (with a burst of up to a minute's worth); past it Quarry answers 429 with `Retry-After`. 0 is no limit. It applies to every token, admin and connector tokens included: a connector pushing in many small requests counts each one, so size the limit for your busiest pusher or send larger batches. Each server counts in its own memory and forgets on restart, so this stops one runaway client, not a determined one: put a proxy in front for real rate limiting. | |
| `limits.max_query_bytes` | `QUARRY_MAX_QUERY_BYTES` | `4096` | Longest search query, over REST, MCP and the memory API's search tool; the memory API's `recall` searches the first this-many bytes of its input. | |
| `limits.max_filter_values` | `QUARRY_MAX_FILTER_VALUES` | `50` | Most values in a search's `sources` and `authors` filters, each. | |
| `limits.search_body_bytes` | `QUARRY_SEARCH_BODY_BYTES` | `65536` | Largest `POST /v1/search` body (at least 1024). | |
| `limits.max_body_bytes` | `QUARRY_MAX_BODY_BYTES` | `8388608` | Largest body for other routes, chiefly pushed documents (`POST /v1/sources/{id}/documents`) and MCP (at least 65536). | |

## fetch

Index-only sources keep no full text; fetching one of their documents
reads it live from the source.

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `fetch.cache_bytes` | `QUARRY_FETCH_CACHE_BYTES` | `67108864` | Memory for live reads kept for 60 seconds, so a document fetched twice in a row is read from the source once (0 turns the cache off). Permissions are checked on every fetch, cached or not. | |
| `fetch.cache_max_document_bytes` | `QUARRY_FETCH_CACHE_MAX_DOCUMENT_BYTES` | `262144` | Largest document kept in that cache: big documents are rarely fetched twice in a minute and would crowd out the rest. | |
| `fetch.reader_ttl_secs` | `QUARRY_FETCH_READER_TTL_SECS` | `600` | How long a source's live reader (with what it caches, such as a workspace's people) is kept between fetches before it is built again. | |

## parse

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `parse.max_file_bytes` | `QUARRY_PARSE_MAX_FILE_BYTES` | `26214400` | Largest file Quarry reads (files, Google Drive, pushed files); larger ones are skipped. Applies to files read after the change. | |
| `parse.max_text_bytes` | `QUARRY_PARSE_MAX_TEXT_BYTES` | `4194304` | Text kept from one document; the rest is not indexed. Applies to documents read after the change. | |
| `parse.pdf_memory_bytes` | `QUARRY_PARSE_PDF_MEMORY_BYTES` | `1073741824` | Heap limit of the child process that reads each PDF (at least 64 MiB). Its Go heap is held to this; its writable memory as a whole (heap, thread stacks, the runtime's own tables) is capped at this plus 256 MiB, which is what it may actually use. A crafted PDF can make the parser allocate far more than its size; the child then fails alone. Text past `parse.max_text_bytes` is not kept here either. | |
| `parse.pdf_timeout_secs` | `QUARRY_PARSE_PDF_TIMEOUT_SECS` | `60` | Time limit of that child process. | |

## access

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `access.list_all_sources` | `QUARRY_LIST_ALL_SOURCES` | `false` | Off, a service or user token lists (`GET /v1/sources`), and may name in a search's `sources` filter, only the sources holding a document its person may read; naming any other gets the same error as naming one that does not exist. A source's name alone (say, `layoffs-2027`) can say too much. On, it sees every source in its scope, as before. Admin tokens always see every source. | **opt-in** |

## connectors

Settings for all sources of a kind. Where a source's config has the same
setting (such as `prune_hours`), the source's own value wins.

**Pruning.** A source whose system does not report every deletion lists
everything it has, now and then, and removes what is gone: a *prune*
([docs/connectors.md](connectors.md#deletions-and-pruning) says what each
connector catches and when). `prune_hours` is how often, per kind; 0 prunes
on every run. A prune that cannot list a part of the source in full (an
error, a rate limit it gives up on, a channel or repository it may no
longer read) removes nothing from that part and is tried again at the next
prune, or within the hour when it gave up altogether. The defaults weigh
how fast a deletion shows against what a listing costs:

- **GitHub, 6 hours.** The listing reads only issue numbers and update
  times page by page (100 to a page) and re-reads only what changed, so it
  is cheap against GitHub's 5,000 requests an hour.
- **Intercom, 24 hours.** Conversations are listed by creation time, 150 to
  a page, with no bodies; a daily listing keeps well inside Intercom's rate
  limit for large workspaces. Articles are few and are listed every run.
- **Google Drive, 24 hours.** Its point is permissions (files a person
  lost with a shared drive, or files only a removed user could see), which
  should not stay stale long. The listing itself is slim: `files.list` for
  ids and permissions only, up to 1,000 files a page, over each crawled
  user's own files and each shared drive once, plus one `drives.list` per
  user and one permissions read per shared drive. What it is not is cheap
  per file in every domain: a file whose permissions the listing doesn't
  show, because the user who listed it may not share it (a file shared
  with them to view), costs one `permissions.list` call, read as its
  owner; so does a shared drive item with a permission of its own. Items
  that only inherit their shared drive's permissions cost nothing more. A
  domain where most files are shared to view therefore spends about one
  call per such file per prune, 100,000 calls for 100,000 files, which
  takes minutes to the better part of an hour against Drive's quotas. The
  prune runs to its end in one run (what it listed is held in memory, so a
  restart starts it over), and the source's Changes wait until it ends.
  Raise `prune_hours` for a large domain where that matters more than how
  soon permissions lost with a shared drive are seen.
- **Slack, 168 hours (a week, Onyx's default).** Slack has no slim listing:
  `conversations.history` returns whole messages and is rate-limited
  (Tier 3, about 50 calls a minute), and a prune reads every channel back
  to `max_history_days`. Messages in the lookback window (7 days) are
  checked on every run anyway, so only older deletions wait for the prune.
  A run spends at most 100 calls on prunes and leaves the rest to the next
  runs, and channels come due spread over the week, so a large workspace's
  prune never holds up new messages.

`reconcile_hours` is the older name of `prune_hours` on GitHub and Intercom
(the settings and a source's config both still accept it). Set alone, it
applies as `prune_hours`; when both are set, `prune_hours` wins and the
server notes it at start. `files` and `google_groups` sources list
everything on every run, so they have no setting.

| Key | Variable | Default | What it does | Security |
| --- | --- | --- | --- | --- |
| `connectors.allow_custom_endpoints` | `QUARRY_ALLOW_CUSTOM_ENDPOINTS` | `false` | Let source configs point API base URLs elsewhere (`api_url`), for tests and proxies. A source's credentials then go wherever its config says. | **opt-in** |
| `connectors.http_timeout_secs` | `QUARRY_CONNECTORS_HTTP_TIMEOUT_SECS` | `120` | Time allowed for one request to a source's API. | |
| `connectors.files.root` | `QUARRY_FILES_ROOT` | (none) | Folder that `files` sources must live under; unset disables them. | |
| `connectors.files.default_acl` | `QUARRY_FILES_DEFAULT_ACL` | (none) | Who may read the files of a `files` source that sets no `acl` (a list in the file; comma-separated in the variable). Unset, such a source is refused: each must say who may read its folder. Setting it, for example to `["public"]`, shares every such folder that widely. | **opt-in** |
| `connectors.github.prune_hours` | `QUARRY_GITHUB_PRUNE_HOURS` | `6` | How often a GitHub source lists every issue and pull request to remove deleted ones (0: every run, at most 8760). A source's `prune_hours` (or `reconcile_hours`) overrides it. | |
| `connectors.github.reconcile_hours` | `QUARRY_GITHUB_RECONCILE_HOURS` | (none) | Older name of `connectors.github.prune_hours`, still read: set alone, it applies as `prune_hours`; `prune_hours` wins when both are set. | |
| `connectors.google_drive.prune_hours` | `QUARRY_GOOGLE_DRIVE_PRUNE_HOURS` | `24` | How often a Google Drive source lists every file of every crawled user, refreshing each file's permissions and removing files no crawled user can open (0: every run, at most 8760). A source's `prune_hours` overrides it. | |
| `connectors.intercom.conversation_access` | `QUARRY_INTERCOM_CONVERSATION_ACCESS` | `assigned` | Who may read an Intercom conversation, for sources that do not set `conversation_access`: `assigned` limits it to the team and teammate it is assigned to (unassigned ones stay with every teammate); `workspace` lets every teammate read every conversation. A source's own setting wins; a source that sets `workspace` is warned about whenever it is made, changed or synced. | **opt-in** (`workspace`) |
| `connectors.intercom.prune_hours` | `QUARRY_INTERCOM_PRUNE_HOURS` | `24` | How often an Intercom source lists every conversation to remove deleted ones (0: every run, at most 8760). A source's `prune_hours` (or `reconcile_hours`) overrides it. | |
| `connectors.intercom.reconcile_hours` | `QUARRY_INTERCOM_RECONCILE_HOURS` | (none) | Older name of `connectors.intercom.prune_hours`, still read: set alone, it applies as `prune_hours`; `prune_hours` wins when both are set. | |
| `connectors.slack.prune_hours` | `QUARRY_SLACK_PRUNE_HOURS` | `168` | How often a Slack source lists every message of every channel back to `max_history_days`, removing threads deleted at the source and threads older than `max_history_days`, and re-reading threads edited or replied to since they were last read (0: every run, at most 8760). A source's `prune_hours` overrides it. | |

## Fixed on purpose

Some limits are not settings, because changing them would break stored
data or let a setting undo a protection:

- **Passage size** (chunking). Every stored passage and vector depends on
  it; changing it means rebuilding the whole index, which Quarry does for a
  new embedding model but which would be a surprising side effect of a
  tuning knob. It is sized to fit 512-token embedding models.
- **The 1,024-byte external id cap.** It keeps ids within what the
  databases index; raising it would make long ids fail at write time.
- **Route timeouts** (30 seconds for most requests, 5 minutes for pushes,
  60 seconds for MCP) and the HTTP server's own timeouts, which are set
  just above them. They interlock; put a proxy in front for anything
  stricter.
- **Sync leases** (30 seconds, 10 for a push, renewed while the run works) and the retry
  back-off after a failure: they keep two servers from syncing one source
  at once.
- **The search log's shutdown write** (at most 3 seconds) and its queue:
  part of the shutdown budget above.
- **Batch sizes** inside connectors and the engine's candidate counts, which
  bound memory per run and per search.
