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
documents written before the upgrade appear once they next change. The
first start that has it also builds an index of document urls
(`documents_url`), for `POST /v1/lookup`; on a large database writes wait
while it builds, as above. Older servers still running write to the log
too (the triggers live in the database), so a rolling upgrade loses no
entries; on Postgres the log needs Postgres 13 or later.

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
