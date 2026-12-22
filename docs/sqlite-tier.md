# The SQLite tier and the tier advisor

Quarry has two storage tiers behind one engine (`store.Backend` plus a
`search.Index`):

- **Postgres** (`store` + `search/postgres`): many
  servers, large workspaces, heavy sync.
- **SQLite** (`sqlite`): one file and one process, no server to run. Built
  for a person or a small team with up to a few hundred thousand passages,
  especially with index-only sources, where full documents are fetched from
  the source when asked for.

`quarry-advise` looks at a workspace before anything is indexed and says
which tier fits.

## Running the server on SQLite

`quarry serve` picks the tier from `QUARRY_DATABASE_URL`: a `sqlite:` (or
`file:`) URL opens that file, created if missing, as both the store and the
search index; anything else is Postgres.

```sh
QUARRY_DATABASE_URL=sqlite:///var/lib/quarry/quarry.db quarry serve   # absolute
QUARRY_DATABASE_URL=sqlite:quarry.db quarry serve                     # relative to the working directory
QUARRY_DATABASE_URL=sqlite:///data/quarry.db                          # in the Docker image, on a volume at /data
```

Hosts other than `localhost` and query options (`?mode=memory`) are
refused. A relative path is made absolute when the server starts, and the
startup log names the file; only `quarry serve` creates it, so `quarry token
create` from another directory fails instead of making an empty database.
The file is created readable by its owner only. `QUARRY_DATABASE_POOL_SIZE`
sets the read connections that serve searches (default: the CPU count, at
most 4); writes always go through one connection.

Everything the server does runs on the file: sync leases and fences, the
scheduled runner, sync history, the search log, tokens, secrets, groups,
partitions, and the background passage-format upgrade (`store.Meta`). Two
Postgres-only steps are skipped because the file does not need them:
pg_search detection (`QUARRY_SEARCH_REQUIRE_BM25` is always met, by FTS5)
and the one-time fill of passage dates and authors, which SQLite reads from
the document.

SQLite holds one writer. Every write takes the writer connection under one
lock (which a write gives up waiting for when its request ends) for a
single short transaction, never across a connector call, so
the sync workers and the API queue for each other's transactions rather
than deadlock; reads use their own connections (WAL) and never wait for a
write. Deleting a source and pruning the search log go 5,000 rows per
transaction, so other writes go on between them. The file lock means one
process: `quarry token create` against a running server's file fails with
"open in another process"; use `POST /v1/tokens` instead, or stop the
server. For the same reason, opening the file frees any sync lease left by
a process that stopped mid-run.

`TestEndToEndSQLite` (in `cmd/quarry`) builds the binary and runs the same
journey as the Postgres end-to-end test on a temporary file: a folder and
a push source, searches over REST, MCP and the memory API as different
people, and a restart on the same file.

## How the SQLite tier works

| Part | Choice | Why |
| --- | --- | --- |
| Driver | `modernc.org/sqlite`, pure Go | No CGO: one static binary that cross-compiles. It ships FTS5. The cost is speed: it is SQLite translated to Go, roughly 1.5 to 3 times slower than the C library. |
| Keyword search | FTS5 with `bm25()`, title weighted 2x, Porter stemming | Real BM25 (inverse document frequency), which Postgres's built-in `ts_rank_cd` lacks. |
| Permissions on keyword search | Rank with FTS5 alone, then keep passages the caller may see; if too few survive, one query that filters as it ranks. A caller who can see under a quarter of the passages (counted from a cached tally per permission token) goes straight to the filtered query | Three times faster than filtering every match when most matches are visible, and a narrow caller (anonymous, one small group, a small tenant in a shared file) never loses a result or pays for repeated deeper rounds. |
| Common query words | In a file of 1,000 passages or more, a word in at least one passage in eight is dropped while a rarer word that matches something remains (cached document frequencies) | FTS5 has no early stopping, so a word like "policy" makes it score most of the file. BM25 gives such words almost no weight, so results barely move (nDCG 0.900 to 0.898 at 100,000 documents) while the slowest searches get three times faster. |
| Page cache | 64 MB cache, 1 GB memory map, lookups by primary key | The defaults (2 MB cache, no map) made fetching a document cost 20 ms at 10,000 documents; now 0.2 ms. |
| Vector search | Scan over every vector in memory the caller may see, permissions checked before scoring; candidates then re-checked against the file | Filtering first means a restricted user never loses recall, which approximate indexes that filter afterwards can. The re-check covers the moment between a commit and the in-memory update, so an unshared document is never found by vector even then. |
| Vector precision | 8-bit in memory, top candidates rescored from the stored float32 vectors | A quarter of the memory and about 1.5 times faster, with the same results in every benchmark. `Options.FullPrecision` keeps float32. |
| Hybrid | Keyword and vector run side by side, merged by score: each list's scores scaled to 0..1 and added, the vector list weighted by `QUARRY_HYBRID_ALPHA` (reciprocal rank fusion with `QUARRY_FUSION=rrf`) | Same fusion as the Postgres index. |
| One process | `Open` takes an exclusive lock on `<file>.lock` (Unix and Windows; Plan 9 and WebAssembly have none) | The in-memory vectors would go stale if another process wrote the file. |
| Query words | Split on anything but letters, digits and combining marks, each word quoted; up to 128 distinct words | FTS5 syntax in a query is read as words, and decomposed accents (common from macOS and PDFs) still match. |

Why not sqlite-vec: it needs CGO (or a WASM build of SQLite), its `vec0`
table is also an exact scan, and it cannot filter on a list of permission
tokens, so permissions would be applied after the nearest neighbours were
chosen. The Go scan does the same work with the filter first.

The file holds the same records as the Postgres store, method for method:
tenants, tokens, sources and their sync leases, documents and passages,
groups, people, partitions and secrets. `sqlite.DB` satisfies
`store.Backend` and `search.Index`: one file is both the store and the
index.

## Tests

`storetest.Run` is one suite for every backend: 22 checks through the
engine and through the backend's own index (so an index leak shows even
though the engine re-checks permissions). It covers permissions in every
search mode, sharing and unsharing, deletes, source deletes, byte-order
range retains, tenants and embedding models kept apart, query text that
looks like search syntax, fetch, sync fences (including a write after
`EndSync`), `SetACL` staying inside its tenant, content modes, failed-source
backoff, records, and searches racing writes. It passes on Postgres (ParadeDB image), SQLite, and SQLite with
full-precision vectors. `go test ./storetest` runs SQLite always and
Postgres when `QUARRY_TEST_DATABASE_URL` is set.

## Benchmark

### The shared benchmark (`quarry-bench`)

`quarry-bench -backend sqlite` runs the shared benchmark against a SQLite
file (`-sqlite-path`, default a temporary file), with the same synthetic
corpus, questions, permission groups and gates as Postgres:

```sh
go run ./cmd/quarry-bench -backend sqlite -docs 100000
```

Synthetic corpus, hashing embedder at 256 dimensions, 4 concurrent
searches, one 4-core machine, 13 December 2026, Postgres on the ParadeDB
image with default settings:

| | SQLite 10k | Postgres 10k | SQLite 100k | Postgres 100k |
| --- | --- | --- | --- | --- |
| nDCG@10 keyword | 0.899 | 0.894 | 0.898 | 0.900 |
| nDCG@10 hybrid | 0.497 | 0.445 | 0.496 | 0.449 |
| Keyword p50 / p95 | 17.1 / 30.8 ms | 11.4 / 16.8 ms | 17.3 / 48.9 ms | 28.6 / 44.9 ms |
| Vector p50 / p95 | 9.8 ms | 9.3 ms | 16.0 / 28.5 ms | 12.6 / 19.2 ms |
| Hybrid p50 / p95 | 25.4 / 40.7 ms | 20.1 / 27.5 ms | 32.8 / 71.3 ms | 35.7 / 51.1 ms |
| Fetch p50 | 0.2 ms | | | |
| Permission leaks | 0 | 0 | 0 | 0 |
| Indexing | | | 1,391 documents/s | 805 documents/s |
| Disk | | | 660 MiB | |

Both pass the shared 150 ms gates at 100,000 documents. Postgres has the
steadier tail; SQLite indexes faster and needs no server. Hybrid quality is
low on both because the hashing embedder adds noise, not meaning.

### The earlier harness

The numbers below come from a SQLite-and-Postgres harness written alongside
this tier (commit ab22c89, before `bench` and `cmd/quarry-bench` landed),
kept because they cover 768 dimensions and 290,000 passages. That harness
wrote and searched through each backend directly, with identical data and
questions. Quality used the bundled sample (36 policy documents, 14
questions in other words than the answers) plus made-up distractor
documents. Every document was in one of four groups, and every question was
asked again as each one-group person and as nobody to count leaks.
Embeddings were the offline hashing embedder, which behaves like a second
keyword matcher: these numbers compare the engines and the plumbing, not
semantic search. They predate the cache, pruning and routing changes above,
so keyword times here are higher than SQLite gives today.

Two kinds of distractors:

- **flat**: eval.py's recipe, every word drawn evenly from the sample's few
  hundred words. Every query word matches a large share of the corpus,
  which is the worst case for keyword search.
- **zipf**: 150 to 600 words per document from a 50,000-word vocabulary with
  realistic word frequencies, so a few words are everywhere and most are
  rare, as in real text.

Run on one 4-core, 15 GB machine on 13 December 2026. Postgres is the
`paradedb/paradedb` image (pg_search 0.28, pgvector 0.8.7) with default
settings, on the same machine.

#### 50,000 zipf documents (72,760 passages), 768 dimensions

| | SQLite | Postgres |
| --- | --- | --- |
| nDCG@10 hybrid / keyword / vector | 0.897 / 0.895 / 0.822 | 0.572 / 0.802 / 0.000 |
| Search p50, hybrid | 26.8 ms | 39.6 ms |
| Search p50, keyword / vector | 4.3 / 19.0 ms | 23.4 / 12.2 ms |
| Search p95, hybrid | 38.7 ms | 54.7 ms |
| Permission leaks | 0 of 210 | 0 of 210 |
| Indexing | 1,121 documents/s | 94 documents/s |
| Disk | 616 MB | 878 MB |

Postgres's vector search found none of the answers: pgvector's HNSW graph
(default `m` and `ef_construction`) works poorly on the hashing embedder's
vectors, where short queries sit far from every document. Without the HNSW
index (an exact scan, which an earlier run of this harness used by mistake)
Postgres's vector quality matches SQLite's at 0.822 but takes 173 ms. Real
embeddings should behave much better under HNSW. At 3,000 documents the
same Postgres run finds 93% of answers by vector, but only 56% for a person
who sees one of the four groups (SQLite: 100%): the index finds nearest
neighbours first and drops what the person may not see afterwards. Rerun with
`QUARRY_EMBEDDINGS_URL` before judging Postgres's vector quality. Keeping
the HNSW index up to date is also why Postgres indexes 12 times slower here.

#### 20,000 flat documents (the eval.py recipe), 384 dimensions

| | SQLite | Postgres |
| --- | --- | --- |
| nDCG@10 keyword | 0.696 | 0.521 |
| Recall@10 within one group, keyword | 0.938 | 0.812 |
| Search p50, keyword / vector | 20.4 / 5.3 ms | 9.0 / 68.5 ms |

Flat distractors are the worst case for FTS5: every query word matches
over half the corpus, and FTS5 has no early stopping (Tantivy and pg_search
skip blocks that cannot make the top results), so it scores every match.

### Where SQLite stops being good enough

200,000 zipf documents, 290,558 passages, 768 dimensions:

| | 8-bit vectors (default) | float32 vectors |
| --- | --- | --- |
| Vector search p50 / p95 | 56 / 66 ms | 87 / 166 ms |
| Keyword search p50 / p95 | 8.6 / 32 ms | 10.5 / 39 ms |
| Hybrid p50 | 73 ms | 99 ms |
| Quality (nDCG@10 hybrid) | 0.897 | 0.897 |
| Process memory after indexing | 1.6 GB | 4.7 GB |
| Vectors in memory after a restart | 219 MB | about 890 MB |
| Startup (loading vectors) | 5 s | |
| File | 2.5 GB | 2.5 GB |
| Indexing | 1,057 documents/s | 991 documents/s |

- **Vector search is the limit.** It is an exact scan, so it grows in
  step with passages times dimensions: about 0.2 ns per dimension per
  passage on 4 cores, plus about 5 ms to rescore. A 50 ms vector search is
  about 250,000 passages at 768 dimensions, 500,000 at 384, or 60,000 at
  3,072. More cores help in proportion.
- **Keyword search is not the limit** on realistic text: under 10 ms at
  290,000 passages. On text where every query word is common it is (20 ms at
  20,000 flat documents).
- **Writes are not the limit** for one workspace: one writer indexes about
  1,000 documents a second with a fast embedder, far above the rate most
  sources change. The embedding API is the real bound on indexing.
- **Startup** grows with passages (about 17 µs each at 768 dimensions), so
  5 s at 290,000.
- **One process.** No second server can serve the same file, so a workspace
  that needs high availability belongs on Postgres whatever its size.

The advisor's default limits follow from this: Postgres when, at twice
today's size, a vector search would pass 50 ms on this machine, the running
process would need over 2 GB, there would be over 500,000 passages, or over
200,000 documents would change a day. The memory limit is for the process
once running; indexing a large batch needs more while it runs.

## The advisor

```sh
go run ./cmd/quarry-advise ~/Documents/handbook
go run ./cmd/quarry-advise -dims 1536 -growth 3 -json ~/shared-drive-export
```

1. **Scan**: lists files and their sizes, kinds and modification times,
   by the files connector's rules (hidden files, size cap, symlinks followed only
   inside the folder and between folders with the same ACL, folders a `.quarry-acl` closes). Nothing is read or
   stored. (`advisor.Scanner` is the interface a connector can implement to
   scan without reading content; `advisor.Dir` is the folder version.)
2. **Estimate**: text per kind (PDFs and slides hold little text for their
   size), passages chunked item by item, file size, memory, indexing time,
   embedding tokens and cost, startup time, and vector search time from a
   scan timed on this machine.
3. **Sample test**: indexes up to 300 items into a throwaway SQLite file,
   writes test questions from them (by default a few of each document's
   rarest words, the way someone half-remembers a page; `QuestionWriter`
   takes a model-written set), and measures how often the right document
   is in the top 10, search speed, and permission leaks across four groups.
   It also measures how much text each kind of file holds, which replaces
   the guessed ratios.
4. **Advise**: SQLite or Postgres with the reasons, and warnings that apply
   to either tier: unreadable formats, poor sample accuracy, any leak.

Set `QUARRY_EMBEDDINGS_URL` (and `_MODEL`, `_KEY`) to test with the real
model; then the sample also measures indexing speed.

## Open items

- pg_search could be benchmarked with tuned settings; the Postgres numbers
  above are out of the box.
- The sample test's built-in questions test finding a known document, not
  understanding paraphrase. A model-written question set is the next step.
- Go has no stable SIMD yet; an assembly or `simd` dot product would make
  the vector scan several times faster and move the limit up.
- Keyword p95 on SQLite grows faster than on Postgres (49 ms against 45 ms
  at 100,000 documents, but 31 against 17 at 10,000). If that matters
  before 100,000 documents, the next step is a smaller FTS5 table (a
  separate title column only) or `detail=column`.
