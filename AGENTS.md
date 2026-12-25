# Operating rules

Quarry is permission-aware search for AI agents: one Go binary with Postgres or one SQLite file, reached over REST, MCP or OpenComputer's memory API. It returns only what the person an agent acts for can open at the source.

## Goal: a standalone service any agent can use

Quarry is a service, not a library. It is deployed once, next to the agents, and every agent reaches it over HTTP. Judge every change against that.

- **Runs anywhere as one process.** One binary or one Docker image, with Postgres or one SQLite file. It migrates its own database on start and needs no other infrastructure. It runs on long-lived hosts (Dokku, Fly, a VM, a container); it is not built for serverless functions, because syncs need a process that stays up.
- **Agents connect with config, not code.** An eve agent (self-hosted or on Vercel) connects with one MCP connection file: Quarry's `/mcp` URL, a service token and the person the turn acts for. Any MCP or HTTP client connects the same way. If connecting an agent needs more than that, the fix belongs in Quarry or in its docs, not in the agent.
- **Who the search runs as comes from the caller.** A service token plus `X-Quarry-Principal` names the person. The agent maps its own caller to that header; Quarry never trusts a principal from anything but a token.
- **Libraries plug in over the API.** open-memory and other libraries call Quarry's documented routes (`docs/api.md`). They never import its code or read its tables, and a route they rely on is versioned and documented here.
- **Small footprint.** Postgres or SQLite only. A new engine or dependency needs a measured reason in the pull request.
- **No made-up numbers.** Defaults come from the benchmark (`bench/`) or a provider's docs, and `docs/settings.md` says which.

## The loop

1. Branch from `main`.
2. Build the change with its tests. Database tests need `QUARRY_TEST_DATABASE_URL` (Postgres with pgvector); without it they skip and the packages still print `ok`, so a run without it is not a full one.
3. Run what CI runs: `gofmt -l .` prints nothing, `go vet ./...`, `go test -race ./...`, and `docker build .`.
4. Open a pull request with what changed, what was proven, and what remains.

## Rules

- **Never log, print or return to a model** a token, connector secret or document a caller can't see.
- **Fail closed.** An unknown principal sees public documents only; a missing ACL hides the document.
- **New connectors** pass the conformance suite (`connector/conformance`) and refuse config keys they don't read.
- **Releases need Daniel's yes for that version.** Merging to `main` isn't one. The `release` workflow makes the tag and the GitHub release; run it as a trial first (README, Releasing).
- **Writing:** docs, errors, commit messages and pull requests lead with the result, in plain words and short sentences.
