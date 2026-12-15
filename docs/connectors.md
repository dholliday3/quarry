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
| `Upsert(document)` | Add or replace the document. Unchanged text and ACL is a no-op; a changed ACL alone is applied without re-embedding. |
| `Delete(external_id)` | Remove one document. Unknown ids are ignored. |
| `Retain(ids)` | These are all the documents the source has now; remove the rest of this source. |
| `RetainRange { from, to, keep }` | These are all the documents with `from <= external_id < to`; remove the others in that range. For a connector that reads one slice at a time, such as one channel's last week. |
| `Group { group, members }` | The full membership of a group token, as emails. Replaces what this source said before about that group. |
| `Person { email, name }` | A display name. |

How a batch is applied:

1. Events are applied in the order the connector sent them.
2. The cursor is saved only after the whole batch is applied. If a batch
   fails, the run stops with the error recorded on the source, and the next
   run starts from the last saved cursor.
3. A batch may be applied more than once (a crash between applying and
   saving). Events must be safe to repeat, which they are when each carries
   full state: the whole ACL, the whole membership.

A connector must report deletions in one of three ways: `Delete` when the
source reports them (a changes feed), `Retain` after a full listing, or
`RetainRange` after a full listing of a slice. It must only send `Retain` or
`RetainRange` after reading the whole set or slice; on any error, return the
error instead.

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
4. Register the kind in `connectors/all`.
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
  {"type": "retain", "keep": ["42", "43"]}
]}
```

A keyed shorthand (`people`, `groups`, `upsert`, `delete`, `retain_range`,
`retain`, applied in that order) is also accepted; send one form or the other.
The whole request is validated before anything is applied, and the push holds
the source's sync lease while it applies, so two pushes never interleave. The
response counts what happened: `{"upserted", "unchanged", "deleted",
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

After each step it checks that the people who can see each document are
exactly the people the source system lets open it. It also checks that every
event is well formed and every ACL token normalized, that replaying a batch
from the previous cursor (as after a crash) changes nothing, that a fresh full
run ends in the same state as the incremental runs, and that `Fetch`, when
implemented, matches what sync indexed and reports deletions as `ErrGone`.

`Case.Start` serves the shared `Model` in your system's own terms and returns
your connectors; the fake is a precise statement of how your connector maps
that system's permissions.

## Connectors today

| Kind | Source | Permissions from | Deletions by | Near-instant |
| --- | --- | --- | --- | --- |
| `files` | A folder under `QUARRY_FILES_ROOT` | `.quarry-acl` files; group members from another source | `Retain` | No; scheduled |
| `slack` | Slack public and private channels | Channel membership; guests excluded from public channels; a channel whose privacy changes is re-read | `RetainRange` per channel window; whole channels when left | Events API webhook |
| `google_drive` | Google Drive, My Drive and shared drives | File permissions, read as the owner when needed | Changes feed | No; scheduled |
| `google_groups` | Google Workspace groups | Directory membership, nested groups flattened | Full membership each run | No; scheduled |
| `github` | Issues and pull requests, with comments, in one owner's repositories | Repository visibility: public to everyone, internal to the organization's members, private to its collaborators | Full listing every `reconcile_hours`; removed repositories every run | No; scheduled |
| `intercom` | Intercom conversations (with replies and internal notes) and Help Center articles | Conversations: the assigned team or teammate (unassigned ones: every teammate), or with `conversation_access: workspace` every teammate; articles: published to everyone, drafts to teammates | Conversations: a full listing every `reconcile_hours`, removed page by page; articles: every run | No; scheduled |
| `push` | Anything | Whatever the sender maps | Any | Whenever the sender sends |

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

### GitHub

```json
{"token": "env:QUARRY_SOURCE_GITHUB_TOKEN", "owner": "acme",
 "repos": ["api", "web"], "emails": {"octocat": "octo@acme.com"}}
```

- `owner` is an organization or a user; `repos` limits the run to those repositories (all of the owner's otherwise).
- `include_issues`, `include_prs` and `include_comments` default to true. Comments are part of the document; Onyx's connector indexes only the body.
- People are matched to GitHub logins by `emails` first, then by the public email on their profile. A collaborator with neither can't be matched, so they won't see private repositories in Quarry; the sync log counts them.
- The token needs read access to issues, pull requests and metadata (classic: `repo`). GitHub lists a repository's collaborators only to someone with push access, so the token's account needs that on private repositories; without it a private repository is indexed but nobody can see it, and the run logs a warning. For internal repositories it also needs to read the organization's members.
- Each run reads what changed since the last one, by update time, then re-reads issues whose comments were edited. Every `reconcile_hours` (6 by default, 0 for every run) a run lists every issue so that deleted ones are removed; an issue it indexed before but no longer lists is read directly first, so a listing that shifted while it was paged can't remove a live issue. A repository whose visibility changes is read again in full, and if its audience narrowed its documents are hidden until then.
- A repository with issues turned off has its pull requests read through the pull requests API.
- A repository whose issues the token can't list is skipped with a warning and keeps what was indexed; the rest of the run goes on.
- Profile lookups are cached for a day and capped at 1,000 per run, so a large organization's people are matched over its first few runs.
- Known gaps: a deleted comment stays in its issue's document until the issue next changes, and with Enterprise Managed Users, guest collaborators listed as organization members can see internal repositories here though GitHub hides them.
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
- Each run reads conversations updated since the last one, with their newest 500 parts. Every `reconcile_hours` (24 by default) a run lists every conversation by creation time and removes deleted ones a page at a time. Articles are listed in full every run; an article indexed before but missing from the listing is read directly before it is removed.
- Rate limits (429) are waited out, up to 15 minutes.
- Unknown config keys are refused, so a misspelt setting can't fall back to a wider default.
- Not indexed yet: tickets and their attributes.
