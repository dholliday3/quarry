# Upgrading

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
  ([Deletions and pruning](connectors.md#deletions-and-pruning)).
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
- **PDFs, Google Sheets and spreadsheets give better text.** Words in a PDF
  used to come out split ("En ter prise") and its lines joined, so keyword
  search missed them; now words and lines are as on the page. Google Sheets
  are indexed with every tab, not only the first, and dates in spreadsheets
  read as dates (`2026-12-01`) instead of a count of days. Text already
  indexed is not read again by itself: a file gets its new text when it
  next changes at the source, or when its source starts over, which any
  change to the source's config does (`PATCH /v1/sources/{id}`). Starting
  over reads every file again; search keeps answering from the old text
  meanwhile. A push source's files get it when they are pushed again.
- **Slack text is as people see it**: `R&D`, not `R&amp;D`, and alerts apps
  post as attachments or blocks have their content. Threads outside the
  lookback window get this when they are next read in full, or when the
  source starts over, as above.
- **An embeddings endpoint that gives vectors of the wrong size is
  refused.** Passages whose vectors were of another size than the model's
  query vectors used to be stored, and vector search never found them. Now
  the push or sync fails, saying so in the source's last error, with its
  deletes and permission changes applied. The first start after upgrading
  looks for documents stored that way and indexes them again.
- **Without an embedding model, `hybrid` searches use keywords alone.** They
  used to mix in the offline hashing embedder, which made results worse:
  0.695 against 0.891 (nDCG@10) on the synthetic benchmark. This is also
  what a search that names no mode gets. `"mode": "vector"` still uses it.
- **Searches with no good match return less.** With an embedding model,
  such a search leaves out documents no more similar to the query than
  unrelated text is, so it can come back empty where it used to return the
  nearest documents however far away. Set `search.min_similarity` to a
  number (`0` for everything) for the old behaviour; a server that sets it
  already sees no change. Results have three new fields, `similarity`,
  `weak` and `missing_words` ([API](api.md#results)).
- **The MCP tools answer in text alone.** `search` and `fetch` used to send
  the same content a second time as `structuredContent`, which doubled their
  size. A program (not a model) that reads that field should call
  `POST /v1/search` and `GET /v1/documents/{id}` instead, whose answers are
  as before with some new fields. MCP `fetch` now returns a document over
  40,000 bytes in parts and says how to read on.
- **Japanese, Chinese, Thai, Lao, Khmer, Burmese and Korean text is found by
  keyword.** A sentence without spaces used to be indexed as one word. On
  Postgres with pg_search the first start rebuilds the BM25 index once, and
  searches wait while it does. Passages already stored are then indexed in
  the background; nothing is embedded again. Stop older servers first:
  passages they write are not indexed this way until their document next
  changes. The same goes for passages written after going back to an older
  build.
- **Credentials in a source config must be references.** The API used to
  accept a Slack, GitHub, Intercom or Google credential written into the
  config, store it in plain text and show it to admins. It now refuses one
  and says how to store it (`PUT /v1/secrets/NAME`, then `secret:NAME`, or
  `env:QUARRY_SOURCE_NAME`). Sources that already have one keep working, and
  show `"[hidden]"` in its place. To clean one up, store the secret and
  `PATCH` the source with the reference; replace the credential too if
  admins should not have seen it. A Google `service_account` given as an
  object counts as a credential even if its private key is a reference: store
  the whole JSON as one secret.
- **Pushes warn about ACL entries that let nobody in**, such as `Public` for
  `public`: the answer has a new field, `warnings`. They are applied as
  before. A `files` source's config with such an entry in `acl` is refused
  when it is created or changed.
- **Tokens can expire** (`expires_at`). Those already made never do. SQLite
  files are marked so that older builds, which would ignore the date, refuse
  them; back up the file first if you may want to go back. On Postgres stop
  older servers first, for the same reason.
- **The newest version of a text comes first**, and the order of results no
  longer changes with `limit`, so some searches put another document first
  than before.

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

The change log (`GET /v1/changes`) starts empty on an existing database:
documents written before the upgrade appear once they next change. On
Postgres the log needs Postgres 13 or later. The first start that has it
also builds an index of document urls, for `POST /v1/lookup`
(`documents_url_hash` in Postgres, a hash index, so a url of any length
fits; `documents_url` in SQLite); on a large database writes wait while it
builds, as above.

The same start adds a `version_hash` column to documents, empty to begin
with (adding it is instant). It digests what readers see of a document, and
the `version` in lookups and changes is made from it and the ACL, so
indexing a document anew (a new embedding model) changes no version and
logs nothing. A document written before the upgrade has none; until it
gets one its version is made from its ACL alone, and an upgrade's rebuild
from stored text leaves it so. When its source writes it with new content,
its version changes and the change is logged, like any other. A write that
fills it in with nothing new (an index-only source crawled again, as after
an upgrade that rebuilds passages) logs nothing, but the version lookup
reports changes once: Quarry keeps no text of an index-only document to
tell whether its text changed, so a change of its text alone at that
write is not logged either (one of its title, url, author or update time
is).

Text is now normalized the same way however often it is normalized: a
line ending in a carriage return before a CRLF, or a text cut at the 4 MiB
limit, came out differently the second time. Such a document gets new
content (and a logged change) the next time its source writes it.

Older servers still running write to the log too (the triggers live in the
database), but not to `version_hash`: new content an older server writes
keeps the document's version and is not logged (a new ACL or url still
is). Stop older servers before starting this release, or, in a rolling
upgrade, expect clients of the change log to miss content changes written
in between.

The log keeps an id, which every cursor names, and every cursor marks the
entry it stands at. Cursors from builds of the log before this release are
answered 410 `cursor_expired` once; their readers start again without one.
Readers' cursors are also answered 410 when the log can no longer vouch
for them: on Postgres, a start that finds the log written under
transaction ids the database has not reached yet (a dump restored into
another cluster) keeps its entries, puts them before the ones to come, and
gives the log a new id; a start that finds the database's cluster
fingerprint changed gives it a new id too. The fingerprint, kept in
`quarry_meta` as `change_log.cluster` and first recorded by this release's
first start, is the cluster's system identifier and timeline
(`pg_control_system()`, `pg_control_checkpoint()`, which stock Postgres
lets any role run; where a managed service doesn't, that part is left out)
and the database's oid: a restore into another cluster or database, a
point-in-time recovery or a failover to a standby expires every cursor
when Quarry next starts. A copy restored over the same database or SQLite
file is caught by each cursor instead: one past the log's end, or whose
place now holds another entry, is answered 410. Restart Quarry after a
restore.

The first start also replaces the log's `document_changes_document` index
with `document_changes_document_uri` (by document, uri and time; on
Postgres the uri by its hash, so a url of any length fits), which a read
needs to date each entry without reading every entry of its document.
Writes wait while it builds, which is quick on a log this young.

## Admin token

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
