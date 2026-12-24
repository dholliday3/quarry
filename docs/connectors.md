# Connectors

A connector brings one source system's documents, and who may read them, into
Quarry. Quarry's core knows nothing about Slack or Drive: it only applies the
**events** below. A connector can be built in (Go, in `connectors/`) or
run anywhere and send the same events over HTTP to a `push` source.

Every built-in connector passes the same conformance suite
(`connector/conformance`). Passing it is what "plugs into the core" means.

## The model

**A document** is one searchable thing in the source: a file, a thread, a page.

| Field | Meaning |
| --- | --- |
| `external_id` | The source's own id. Stable for the document's life, unique within the source. At most 1024 bytes of UTF-8 with no NUL; a document with an id outside that is skipped and counted as failed. |
| `title` | Shown in results, and searched as the start of the text. |
| `text` | Plain text. Or send `file` (`name`, `content_base64`) and Quarry extracts the text from PDF, Word, PowerPoint, Excel, HTML, Markdown or plain text. |
| `url`, `author`, `updated_at` | Optional. `updated_at` is Unix seconds. |
| `acl` | Who may read it: the full list of tokens, replacing the previous list. |

**ACL tokens.** A person may read a document when they hold at least one of its tokens.

| Token | Held by |
| --- | --- |
| `public` | Everyone in the tenant. |
| `user:<email>` | That person. |
| `domain:<example.com>` | Everyone whose email is at that domain. |
| `group:<namespace>:<id>` | The members the source reports for that group. |

Any other entry, such as `Public` or a bare email address, lets nobody in. It
is kept, so a typo can hide a document but never open it, and the answer to
the push names it in `warnings` (up to 20) with what was probably meant. A
sync writes the same to the server's log.

A source may only report members of groups in namespaces it owns: built-in
kinds own theirs (`slack`, `google`), every source owns the namespace named
like the source, and an admin can grant more in the source's config
(`"group_namespaces": ["files"]`). Otherwise one push source could add
anyone to a private Slack channel's group. A connector token is stricter
still: it may only report groups named after its own source. Documents may
carry any group token.

A connector maps the source's own permissions to these tokens, from the
source's authoritative data, and never widens them. When it cannot read a
document's permissions, the document is visible only to the people it knows
can open it, never to everyone.

## Events

A connector returns **batches**. Each batch holds events, a cursor, and
whether another batch follows in this run.

| Event | Effect |
| --- | --- |
| `Upsert(document)` | Add or replace the document. Unchanged text and ACL is a no-op; a changed ACL alone is applied without re-embedding. When both change, the stored text is open only to people both ACLs name until the new text is embedded and stored; a group and a person it may hold count as nobody in common. |
| `Delete(external_id)` | Remove one document. Unknown ids are ignored. |
| `Retain(ids)` | These are all the documents the source has now; remove the rest of this source. |
| `RetainRange { from, to, keep }` | These are all the documents with `from <= external_id < to`; remove the others in that range. For a connector that reads one slice at a time, such as one channel's last week. |
| `SetACL { external_id, acl }` | Replace a stored document's ACL, leaving its text as it is; an id not stored is ignored. For a prune that reads permissions without content. |
| `Group { group, members }` | The full membership of a group token, as emails. Replaces what this source said before about that group. |
| `Person { email, name }` | A display name. |

How a batch is applied:

1. Events are applied in the order the connector sent them.
2. The cursor is saved only after the whole batch is applied. If a batch
   fails, the run stops with the error recorded on the source, and the next
   run starts from the last saved cursor. When only embedding fails (an
   endpoint that is down, a spent quota), the batch's deletes, groups and
   permission changes are applied first; its new text, and any batch after
   it, wait for the next run.
3. A batch may be applied more than once (a crash between applying and
   saving). Events must be safe to repeat, which they are when each carries
   full state: the whole ACL, the whole membership.

A connector must report deletions in one of three ways: `Delete` when the
source reports them (a changes feed), `Retain` after a full listing, or
`RetainRange` after a full listing of a slice. It must only send `Retain` or
`RetainRange` after reading the whole set or slice; on any error, return the
error, or leave that set or slice as it is (see
[Deletions and pruning](#deletions-and-pruning)).

## Writing a built-in connector

1. Implement `connector.Connector` (`connector/connector.go`): one method,
   `NextBatch(ctx, cursor)`, that returns a `Batch`. Keep what you need
   between batches in the cursor (a JSON string is fine): a page token, a
   changes token, a timestamp. A cursor you cannot parse is an error, not a
   silent restart.
2. Read secrets from the source config with `secret:NAME` (stored encrypted)
   or `env:QUARRY_SOURCE_NAME` references; the sync runner resolves them
   before your factory runs. Point API base urls through `Env.Endpoint`, so a
   config can only aim elsewhere when the server allows custom endpoints.
3. Optionally implement `connector.Fetcher` (`Fetch(ctx, externalID)`), which
   reads one item live with its current permissions. Sources of a kind that
   can fetch may run in `index_only` content mode, keeping passages but no
   full text in Quarry.
4. Register the kind in `connectors/all`, naming the config keys that hold
   credentials: the API takes those only as references and never shows them.
5. Run `conformance.Run` from your package's tests (below).

## Content modes

Each source has a `content_mode`:

- `full` (default): Quarry keeps each document's full text; `GET
  /v1/documents/{id}` and the MCP `fetch` tool return it from Postgres.
- `index_only`: Quarry keeps the passages search needs, their embeddings,
  ACLs and metadata, but not the whole document. Fetching reads the item
  live from the source through `Fetch`, checks the source's current
  permissions as well as the stored ones, and reuses the result for a minute.
  Search behaves the same in both modes.

## Writing a connector in another language: the push API

Create a source of kind `push`, mint a connector token for it (`POST
/v1/tokens` with `{"kind": "connector", "source_id": ...}`; it can push to
that source and do nothing else), then send events in order:

```
POST /v1/sources/{source_id}/documents
Authorization: Bearer <connector token>
Content-Type: application/json

{"events": [
  {"type": "person", "email": "ana@acme.com", "name": "Ana Ruiz"},
  {"type": "group", "group": "group:wiki:eng", "members": ["ana@acme.com"]},
  {"type": "upsert", "document": {"external_id": "42", "title": "Roadmap", "text": "...",
     "url": "https://wiki.example/42", "updated_at": 1765000000, "acl": ["group:wiki:eng"]}},
  {"type": "delete", "external_id": "17"},
  {"type": "retain_range", "from": "2026/", "to": "2027/", "keep": ["2026/a", "2026/b"]},
  {"type": "acl", "external_id": "43", "acl": ["user:ana@acme.com"]},
  {"type": "retain", "keep": ["42", "43"]}
]}
```

A keyed shorthand (`people`, `groups`, `upsert`, `delete`, `retain_range`,
`retain`, applied in that order) is also accepted; send one form or the other.
The whole request is validated before anything is applied, and the push holds
the source's sync lease while it applies, so two pushes never interleave: one
waits up to 15 seconds for another, then gets 409. A server that crashes
during a push holds up the source for at most 10 seconds, so the next push
waits and then goes through. The response counts what happened: `{"upserted", "unchanged", "deleted",
"groups", "people"}`.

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

`conformance.Run(t, conformance.Case{...})` (in `connector/conformance`)
runs one scenario against a connector talking to a fake of its own system
(a fake Slack Web API, a fake Google Drive and Directory API, a folder on
disk), applying events in memory exactly as the engine does:

1. A full sync of four documents: one for everyone, one for one person, one
   for a team, one for two people.
2. A sync with nothing changed changes nothing.
3. An edit and a new document.
4. A document is shared with someone else instead.
5. The team's membership changes.
6. A document is deleted.
7. One part of the source (a channel, a repository, a user) starts failing
   for good, while other documents, permissions and the team keep changing.

After each step it checks that the people who can see each document are
exactly the people the source system lets open it. It also checks that every
event is well formed and every ACL token normalized, that replaying a batch
from the previous cursor (as after a crash) changes nothing, that a fresh full
run ends in the same state as the incremental runs, and that `Fetch`, when
implemented, matches what sync indexed and reports deletions as `ErrGone`.
In the last step, the failing part keeps what was indexed of it and everything
else must still follow the source within three runs, failed ones included; set
`Case.Break` to say how your source fails.

`Case.Start` serves the shared `Model` in your system's own terms and returns
your connectors; the fake is a precise statement of how your connector maps
that system's permissions.

## Connectors today

| Kind | Source | Permissions from | Deletions by | Near-instant |
| --- | --- | --- | --- | --- |
| `files` | A folder under `QUARRY_FILES_ROOT` | `.quarry-acl` files; group members from another source | `Retain` every run | No; scheduled |
| `slack` | Slack public and private channels | Channel membership; guests excluded from public channels; a channel whose privacy changes is re-read | `RetainRange` per channel window every run; whole history every `prune_hours`; whole channels when left | Events API webhook |
| `google_drive` | Google Drive, My Drive and shared drives | File permissions, read as the owner when needed | Changes feed; a listing of every user's files every `prune_hours`, refreshing permissions too | No; scheduled |
| `google_groups` | Google Workspace groups | Directory membership, nested groups flattened | Full membership each run | No; scheduled |
| `github` | Issues and pull requests, with comments, in one owner's repositories | Repository visibility: public to everyone, internal to the organization's members, private to its collaborators | Full listing every `prune_hours`; removed repositories every run | No; scheduled |
| `intercom` | Intercom conversations (with replies and internal notes) and Help Center articles | Conversations: the assigned team or teammate (unassigned ones: every teammate), or with `conversation_access: workspace` every teammate; articles: published to everyone, drafts to teammates | Conversations: a full listing every `prune_hours`, removed page by page; articles: every run | No; scheduled |
| `push` | Anything | Whatever the sender maps | Any | Whenever the sender sends |

See [Deletions and pruning](#deletions-and-pruning) for when each one notices
that something was deleted at the source.

Every built-in connector refuses a config key it doesn't read when the source
is created, so a misspelt setting can't quietly fall back to a default that is
often the widest one (every repository, every channel, public). A source
stored before keys were checked keeps syncing: the server ignores the unknown
keys and logs a warning naming them (never their values) on each sync and live
read.

### Files

```json
{"path": "handbook", "acl": ["public"], "url_prefix": "https://git.example/docs"}
```

- `path` is a folder inside `QUARRY_FILES_ROOT`; after symlinks it must still be inside it. `acl` applies where no `.quarry-acl` does, and is required: a source without one is refused, unless the server sets `connectors.files.default_acl` (`QUARRY_FILES_DEFAULT_ACL`), a security opt-in. Write `["public"]` to share a folder with everyone.
- A `.quarry-acl` holds one token per line and applies to its folder and everything below, until a deeper one replaces it. One that names nobody, or that can't be read, hides its folder: nothing in it is indexed.
- Hidden files and folders (a name starting with a dot) and files over the size cap are skipped. Symlinked folders are not walked.
- A symlink to a file is read as its target, and followed only when the target is inside the folder, not hidden, a kind Quarry reads, and in a folder with the same ACL as the link's own. A link across ACLs is skipped (its target is indexed in its own right), so a link can neither publish a private file nor show its own name to the readers of another folder.
- Each run reads only files whose size, modification time or ACL changed, and ends by removing files that are gone. A large folder is read over several batches from one walk; each batch reads the `.quarry-acl` files again, so one changed mid-run applies to the files sent after it.

### Slack

```json
{"token": "env:QUARRY_SOURCE_SLACK_TOKEN", "include_private": false, "channels": ["general"]}
```

- `token` is a bot token with `channels:read`, `channels:history`, `users:read` and `users:read.email`, and for `include_private` also `groups:read` and `groups:history`. Quarry reads the channels the bot is in; `channels` limits it to those names or ids.
- Each thread is a document. When a message has no text of its own, as many apps' alerts don't, its headers, sections, attachments and file names are indexed instead. A message with nothing to read makes no document, and a preview of a message from elsewhere is left out: its channel may not be open to the same people.

### Google Drive

```json
{"service_account": "env:QUARRY_SOURCE_DRIVE_KEY", "users": ["ana@acme.com"]}
```

- The service account acts for each user in `users`, or for everyone in the domain with `"all_users": true` and `admin`, the account the user list is read as. It needs domain-wide delegation with the `drive.readonly` scope, and `admin.directory.user.readonly` for `all_users`.
- Docs, Sheets and Slides are exported and indexed as text, every tab of a Sheet included (only the first when the whole is too large to export); PDF, Office and text files are read as [files](#the-model) are. Anything else, and an export over [Google's size limit](https://developers.google.com/workspace/drive/api/reference/rest/v3/files/export), is found by its title.
- Rate limits are waited out, whether Google answers 429 or, as it mostly does, 403 with `rateLimitExceeded` or `userRateLimitExceeded`. One that lasts past about two minutes, or a daily limit, fails the run, and the next run resumes; no file is taken for deleted or indexed without its text because of one.
- A user Drive can't be read as (suspended or deleted while still in `users`, or refused the API by their domain, a 403) is passed over with a warning in the log, and everyone else still syncs. Until they are taken out of `users` or can be read again, prunes refresh permissions but remove nothing, and `last_prune_error` names them. When nobody can be read, the run fails.

### GitHub

```json
{"token": "env:QUARRY_SOURCE_GITHUB_TOKEN", "owner": "acme",
 "repos": ["api", "web"], "emails": {"octocat": "octo@acme.com"}}
```

- `owner` is an organization or a user; `repos` limits the run to those repositories (all of the owner's otherwise).
- `include_issues`, `include_prs` and `include_comments` default to true. Comments are part of the document; Onyx's connector indexes only the body.
- People are matched to GitHub logins by `emails` first, then by the public email on their profile. A collaborator with neither can't be matched, so they won't see private repositories in Quarry; the sync log counts them.
- The token needs read access to issues, pull requests and metadata (classic: `repo`). GitHub lists a repository's collaborators only to someone with push access, so the token's account needs that on private repositories; without it a private repository is indexed but nobody can see it, and the run logs a warning. For internal repositories it also needs to read the organization's members.
- Each run reads what changed since the last one, by update time, then re-reads issues whose comments were edited. Every `prune_hours` (6 by default, 0 for every run; `reconcile_hours` is its older name and still works) a run lists every issue so that deleted ones are removed; an issue it indexed before but no longer lists is read directly first, so a listing that shifted while it was paged can't remove a live issue. A repository whose visibility changes is read again in full, and if its audience narrowed its documents are hidden until then.
- A repository with issues turned off has its pull requests read through the pull requests API.
- A repository whose issues GitHub won't list (the token can't read them, or any other refusal but a bad token or a rate limit) is skipped with a warning and keeps what was indexed; the rest of the run goes on.
- Issue lists are read by the cursor GitHub gives with each page, as it refuses the later pages of a long list (thousands of issues) by page number.
- Profile lookups are cached for a day and capped at 1,000 per run, so a large organization's people are matched over its first few runs.
- Known gaps: pull request reviews and their inline comments aren't indexed, only the conversation's comments; a deleted comment stays in its issue's document until the issue next changes, and with Enterprise Managed Users, guest collaborators listed as organization members can see internal repositories here though GitHub hides them.
- Rate limits are waited out, up to 15 minutes; a longer wait fails the run and the next run resumes.
- `api_url` points at GitHub Enterprise Server and needs `QUARRY_ALLOW_CUSTOM_ENDPOINTS`.

Ported from the shape of Onyx's MIT-licensed GitHub connector (Copyright (c) 2023-present DanswerAI, Inc.); the permission handling is Quarry's own.

### Intercom

```json
{"token": "env:QUARRY_SOURCE_INTERCOM_TOKEN", "region": "us",
 "conversation_access": "assigned"}
```

- Intercom has no Go SDK and Onyx has no Intercom connector, so this one is written against Intercom's REST API (version 2.11).
- `region` is `us` (default), `eu` or `au`. `conversations` and `articles` default to true.
- The token is an access token from an Intercom app with read access to conversations, teammates, teams and articles.
- Conversations are never visible to customers. By default (`conversation_access: "assigned"`) each conversation is limited to its assigned team and teammate; unassigned ones stay with every teammate. Intercom's API doesn't say which teammates may see everything regardless, so this can hide a conversation from someone who could open it in Intercom, never the other way round. `"workspace"` lets every teammate see every conversation, as in Intercom's default permissions; it is a security opt-in, logged as a warning whenever such a source is made, changed or synced. The server's `connectors.intercom.conversation_access` setting (`QUARRY_INTERCOM_CONVERSATION_ACCESS`) applies to sources that don't set it.
- Changing `conversation_access` makes the next run read every conversation again; switching to `"assigned"` hides them until each is read. So does any config change (`PATCH /v1/sources/{id}`) on an assigned source, since it starts the source over. A teammate who leaves Intercom loses access at the next run.
- Every teammate Intercom lists counts, including those without an inbox seat. Published articles are treated as public; if your Help Center is private, set `"articles": false` or expect them to be readable by everyone in Quarry.
- Each run reads conversations updated since the last one, with their newest 500 parts. Every `prune_hours` (24 by default; `reconcile_hours` is its older name and still works) a run lists every conversation by creation time and removes deleted ones a page at a time. Articles are listed in full every run; an article indexed before but missing from the listing is read directly before it is removed.
- Rate limits (429) are waited out, up to 15 minutes.
- Unknown config keys are refused, so a misspelt setting can't fall back to a wider default.
- Not indexed yet: tickets and their attributes.

## Deletions and pruning

Most sources don't tell Quarry everything that was deleted. Slack has no
deletion feed a bot can replay; Drive's Changes feed doesn't list, one by
one, the files a person lost when they left a shared drive; GitHub and
Intercom list what changed, not what went. So connectors **prune**: now and
then they list every id the source has (a slim listing, with no message
bodies, file downloads or embeddings) and send `Retain` or `RetainRange`
for what they listed. This is what Onyx calls "Prune Every"; the same
listing refreshes permissions where it can read them.

**How often.** Each pruning kind has a `prune_hours` setting
(`connectors.<kind>.prune_hours`, see [settings](settings.md#connectors)),
which a source's own config can override with `"prune_hours": N`. 0 prunes
on every run; the most is 8760 (a year). The time of the last prune is kept
in the source's cursor, so the schedule survives restarts, and
`GET /v1/status` shows it per source as `last_prune_at`, with
`last_prune_error` saying what the last prune could not list.

**A prune never removes from an incomplete listing.** A connector sends
`Retain` or `RetainRange` for a scope (the whole source, a channel, a
repository, a stretch of one) only after every page of that scope was read
without an error. Any error on any page, a rate limit the connector gave
up waiting for, a 403 or 404 on the scope, or a scope that changed mid-way
(such as a channel the bot was removed from) leaves that scope as it is:
the reason is logged and shown as `last_prune_error`, and the next prune
lists it again. Built-in connectors gather a prune's ids with
`connector.Listing`, which yields the event only once its listing is
complete. A listing that returns nothing at all, with no error, when the
source had documents before is also refused (GitHub, Intercom, Drive):
that is more often a token that lost access than a source emptied. A
failing prune never stops a source's normal sync.

| Kind | Caught on every run | Caught by the prune | `prune_hours` default |
| --- | --- | --- | --- |
| `files` | Everything: each run walks the whole folder and ends with `Retain`. A folder that can't be listed fails the run before the `Retain`, so its files stay until it can. | (every run) | none; every run |
| `google_groups` | Everything: each run reads every group's full membership. A listing that fails on any page fails the run with nothing applied, so no membership is emptied or cut short. | (every run) | none; every run |
| `slack` | Threads deleted in the lookback window (`lookback_days`, 7), edits and replies there; channels the bot left, that were archived or deleted, or that went out of scope, removed whole. | Threads older than the window deleted at Slack; threads older than `max_history_days`, dropped; threads whose root was edited or that got a reply after they left the window, read again. | 168 (a week) |
| `google_drive` | Edits, trashed files, shares added or removed, files a user lost when no other crawled user can open them (Changes feed). | Every file's permissions, read again (shared drive membership included); files no crawled user can list any more, such as those only a user no longer crawled could see, or those lost with a shared drive. | 24 |
| `github` | Edits; repositories removed, made unreadable or out of scope (removed whole); visibility changes. | Deleted and transferred issues and pull requests. | 6 |
| `intercom` | Edits; conversations listed as changed but gone when read; deleted or unpublished articles (articles are listed in full every run). | Deleted conversations. | 24 |
| `push` | Whatever the sender sends. | Send a full-state run now and then. | n/a |

Per connector:

- **Slack.** After a run's channel reads, due prunes list each channel's
  history older than the lookback window, newest first, five pages (about
  1,000 messages) per batch, so a large workspace is pruned over many
  batches and never held in memory at once. Only a page with no cursor to
  go on ends a channel's listing; an empty page that still carries a
  cursor is followed, and empty pages that do not get further fail the
  listing. Each stretch listed in full ends with `RetainRange` over it;
  the last reaches the start of the channel, so threads older than
  `max_history_days` are dropped as a first full read drops them. Slack has
  no listing without message bodies, so the prune uses what it is sent: a
  thread whose root was edited, or whose latest reply is newer than the
  channel's last complete listing, is read again (one
  `conversations.replies` call); unchanged threads are not. A thread that
  cannot be read again is left as it is and read at the next prune; it
  does not stop the channel's prune, whose completeness rests on the
  history pages alone. A reply edited or deleted inside an old thread, with
  its root unchanged, is not seen.

  Prunes never hold up new messages: a run spends at most 100 Slack calls
  on them (history pages, thread re-reads and channel checks; about two
  minutes at Slack's Tier 3 rate), then ends, and the next runs go on
  where it stopped, after reading the directory and every channel's new
  messages. Each channel keeps its own schedule. A channel seen for the
  first time, or for the first time since upgrading, gets a point in the
  interval picked from its id, so a workspace's channels come due spread
  over the week instead of all at once. A channel whose listing fails
  keeps what is not yet listed, and its prune goes on from the stretch that
  failed after a backoff (an hour, doubling with each failure up to
  `prune_hours`), so a failing channel is not listed again on every run. A
  prune taken up after its run was interrupted first checks the channel
  with `conversations.info`; one the bot can no longer read, or whose
  privacy changed, has its prune dropped, and the next run's directory
  removes it or reads it again in full with its new ACL.

  A channel the bot was removed from is acted on by the run's directory
  listing, which removes its threads whole: the bot can no longer read it,
  which Onyx also treats as gone. A failed read never removes anything: a
  channel the bot loses mid-run is passed over, and the next directory
  removes it. A run whose directory is over 30 minutes old (a long first
  sync, or one taken up after a failure) reads it again, then goes on with
  the channels it had left, so memberships and privacy never wait for the
  run to end. The first prune of each channel after
  upgrading reads again every old thread that has replies, since when each
  was last read is not known.
- **Google Drive.** After a run's crawls and Changes, a due prune lists
  every file again with `files.list`, asking only for ids, owners and
  permissions (up to 1,000 a page): first each crawled user's own files
  (`corpora=user`: My Drive and what is shared with them), then each shared
  drive they are members of, once, as a member who manages it when one is
  crawled (`corpora=drive`; the drives come from `drives.list` as each
  user). It never uses `corpora=allDrives`, which may answer with only part
  of the files and `incompleteSearch`; every listing, crawl or prune, asks
  for `incompleteSearch`, and one that reports it counts as failed. Each
  file's ACL is sent with `SetACL`, so no content is downloaded or embedded
  again, and a changed ACL applies at once. A shared drive item that only
  inherits the drive's permissions (all of them, or some, as in a folder
  with limited access) takes them from the drive's, read once per prune;
  a file whose permissions the listing doesn't show otherwise costs one
  `permissions.list` call (as its owner, for a My Drive file). When every
  listing has ended, `Retain` keeps the union of what they listed. A
  failure anywhere (a page, a user's `drives.list`, a shared drive's
  listing) removes nothing, since a file only that scope holds would look
  deleted; the prune is tried again within the hour. A user Drive refuses
  (a 403, or no token) is passed over instead, so the others' permissions
  are still refreshed; that prune removes nothing either, and the next is
  due after `prune_hours`. A file someone lost, that nobody else
  read can open, is removed though such a user might still have it: Quarry
  can't tell, and won't show it to them on a guess. Once they can be read
  again they are crawled from the start, which brings back what they have.
  The union is kept in memory, not in the cursor, so a prune runs to its
  end within one run, holding the source's Changes until it ends, and a
  prune interrupted by a restart starts over
  ([settings](settings.md#connectors) says what it costs). A new source, or one whose config changed, prunes right after
  its first crawl, so files only a user no longer listed could see go at
  once. A shared drive is listed as one member, so a folder with limited
  access that this member cannot open, but another crawled member can,
  would look deleted, and its files would come back only with their next
  change. Managers are the members most likely to see every folder, which
  is why a manager lists the drive when one is crawled; a domain that
  limits folders in shared drives should crawl a manager of each.

  A file whose permissions nobody can read (its owner is outside the
  domain, and the users who see it may not share it) is open to the
  crawled users named in its permission ids, else to its owner. That
  depends on the file alone, so the crawl, the Changes feed and a prune
  give it the same ACL whichever user read it. A crawled user who sees it
  only through a group is not named there, and so does not find it.
- **GitHub.** A prune lists every issue by creation time, reading in full
  only those updated since the last run. A repository whose listing fails
  part way is left as it is and named in `last_prune_error`; one that keeps
  failing (a server error, a rate limit longer than 15 minutes) fails the
  run, and the next run goes on from the page that failed. Up to 100
  indexed issues missing from a listing are read one by one before they are
  removed, so a listing that shifted while it was paged can't remove a
  live issue.
- **Intercom.** A prune lists every conversation by creation time and
  removes, page by page, the ids missing from the range each page covers;
  a page that fails fails the run, having removed only from ranges listed
  in full, and the next run goes on from there. Conversations created in
  one second beyond what a page can carry are left to the next prune, and
  `last_prune_error` says so.

