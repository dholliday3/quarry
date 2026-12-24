# quarry-bench

`quarry-bench` is the gate that decides whether Quarry's search is good and
fast enough to ship. It runs Quarry in process (no HTTP): it loads a corpus
into a fresh database, indexes it with the chosen search backend and
embedder, runs every labelled query in keyword, vector and hybrid modes as a
real person, checks that nobody sees a document they may not, measures
latency, indexing speed and resource use, and compares the numbers with the
thresholds in `bench/gates.json`. It prints a markdown report, writes the
full results as JSON, and exits with status 1 when a gate fails (2 on an
error).

The benchmark runs on a developer's machine, not in CI: a cold BEIR run
embeds tens of thousands of passages on the CPU, which takes hours on a
small CI runner.

## Run it

```sh
bench/run-local.sh scifact            # one BEIR dataset with a real embedding model
bench/run-local.sh synthetic 100k     # the synthetic corpus (10k, 100k or 1m)
bench/run-local.sh all                # scifact, nfcorpus, fiqa and synthetic 100k
bench/run-local.sh scifact -- -queries 50   # flags after -- go to quarry-bench run
```

The script does everything a run needs:

- **Postgres**: `QUARRY_BENCH_DATABASE_URL` if set; otherwise it starts
  ParadeDB (`paradedb/paradedb:0.28.0-pg17`) with docker as the container
  `quarry-bench-pg` on port `QUARRY_BENCH_PG_PORT` (54329).
- **Embeddings** (BEIR only): any OpenAI-compatible endpoint from
  `QUARRY_BENCH_EMBED_URL`, `QUARRY_BENCH_EMBED_MODEL` and
  `QUARRY_BENCH_EMBED_KEY`; otherwise it starts Text Embeddings Inference
  on the CPU with `BAAI/bge-small-en-v1.5` and `--auto-truncate` as
  `quarry-bench-tei` on port `QUARRY_BENCH_TEI_PORT` (8080). Queries get
  bge's prefix (`Represent this sentence for searching relevant passages: `)
  unless `QUARRY_BENCH_QUERY_PREFIX` says otherwise; set it empty for none.
  The synthetic corpus uses the offline hash embedder.
- **Datasets**: `bench/fetch-beir.sh` downloads them into `bench/data`.
- **Vectors**: model vectors are kept in `bench/embed-cache`
  (`-embed-cache`), so only the first run on a dataset embeds it; later
  runs take minutes.
- **Results**: each run's markdown report is printed and kept, with its
  JSON, in `bench/results/<time>/`; with more than one run it also prints
  them side by side. The exit status is 1 when a gate failed and 2 when a
  run could not finish.

Containers it starts are left running for the next run; `docker rm -f
quarry-bench-pg quarry-bench-tei` removes them. `bench/data`,
`bench/embed-cache` and `bench/results` are not committed.

To run `quarry-bench` by hand:

```sh
go build -o quarry-bench ./cmd/quarry-bench
./quarry-bench run -pg-url postgres://postgres@localhost:5432/postgres -passages 10k
```

## What it measures

| Measure | How |
| --- | --- |
| nDCG@10, Recall@10, MRR@10 | BEIR's definitions (pytrec_eval): graded relevance with linear gain, unjudged documents count as 0, the ideal ranking comes from every judgement of the query. Scored per document: Quarry returns documents, each built from its best passages. Synthetic queries are asked as a person who may see the answer, and scored against the judged documents that person may see. |
| Latency p50/p95/p99, QPS | Every query once per mode, `-concurrency` at a time, after `-warmup` unmeasured queries. A search's time includes expanding the person into their permission tokens (one Postgres query), the query embedding and the engine's result assembly, as the API pays for every request; it excludes HTTP. |
| Indexing | Documents and passages per second through `engine.Apply` with `-index-workers` concurrent batches of `-index-batch` documents, embedding included. `VACUUM ANALYZE` afterwards (as autovacuum would do soon after a bulk load) is reported but not counted. |
| Permissions (synthetic) | For `-perm-queries` sampled queries, each query is searched in every mode as the asker, a contractor, someone outside the answer's group and a random person. Every result is checked against the generator's own record of who may see what, which never touches Quarry's ACL code. Any result the person may not see, or an id the dataset does not know, is a leak. Also reports Recall@10 of the relevant documents each person may see. |
| Resources | Postgres: `pg_total_relation_size` of `documents` and `passages` with heap, TOAST and every index (`passages_bm25`, `passages_hnsw_<dims>`, ...). SQLite (`-backend sqlite`): the file and the vectors held in memory. The bench process's RSS and peak RSS. |
| Content modes | `-content-compare` documents loaded twice more, into a `full` and an `index_only` source: bytes stored per document (rows of both tables) and `Fetch` latency for each, every document fetched once so index-only reads miss the live cache. Live reads come from the dataset in process; `-fetch-delay` adds a simulated source round trip. `-content-mode` sets the mode of the main corpus, so storage of the two modes can also be compared at full scale. |

## Datasets

### Synthetic enterprise corpus

`-dataset synthetic` (the default) generates a company's documents from a
seed (`-seed`), deterministically: the same seed and size always give the
same text, people, groups, permissions and queries. `-passages` sets the
size in passages, the unit Quarry indexes (400-word chunks), so tiers are
comparable across backends:

| Tier | Documents | People / groups | Postgres (pg_search + HNSW at 256 dims) | Load time here |
| --- | --- | --- | --- | --- |
| `10k` | ~5,800 | 250 / 41 | ~65 MiB | ~6 s |
| `100k` | ~57,500 | 2,500 / 416 | ~600 MiB | ~95 s |
| `1m` | ~575,000 | 3,000 / 500 | ~6 GiB (more with larger embeddings) | ~20-30 min |

What is in it:

- **Kinds**: Slack threads (40% of filler, short, `@name:` turns), tickets,
  wiki pages and Drive documents (long; several passages each).
- **Text**: sentences drawn from function words, eight department
  vocabularies (engineering, sales, support, HR, finance, marketing, legal,
  product), shared business words and 20,000 made-up rare words, each list
  sampled with a Zipf law, so term statistics look like real text and BM25's
  inverse document frequency matters.
- **People and groups**: about one person per 40 passages (100 to 3,000),
  8% of them contractors on another domain; groups (teams and channels)
  with Zipf-distributed sizes.
- **Permissions**: per document, roughly 12% public, 20% domain-wide
  (employees only), 52% one or two groups and 16% named people, varying by
  kind (Slack mostly channels and DMs, wiki mostly public or domain-wide).
- **Labelled queries** (`-queries`, default 300): the corpus has "stories",
  projects with a unique codename (such as *Moxzarzar account*) and three
  aspects each (rollback plan, budget, on-call owner and 13 more). Each
  aspect has one primary document (grade 2) and up to two Slack threads or
  tickets that mention it (grade 1). The project's other aspects are hard
  negatives that repeat the codename, and 10% of other documents mention a
  random codename in passing. Each query is one of three styles:
  - *named*: the codename and the aspect's name ("moxzarzar account vendor
    selection");
  - *paraphrase*: the codename in other words than the document's ("which
    supplier did we choose for moxzarzar");
  - *detail*: no codename, but a distinctive phrase only the primary
    document contains ("who can grant the lorasmi nenetor access").
  The report breaks nDCG down by style.

`quarry-bench gen -passages 100k -out testdata/synth-100k` writes the same
corpus in BEIR's layout (plus each document's kind and ACL, each query's
asker, and `groups.jsonl`) to keep or feed to other tools.

### BEIR

`-dataset <folder>` reads a BEIR dataset: `corpus.jsonl`, `queries.jsonl`
and `qrels/test.tsv` (`-split` picks another qrels file). Documents are
public and queries are asked by one reader. The dataset is named after its
folder, which is what gates match (`-name` overrides). `-max-docs` keeps
every judged document and fills up to that many; `-queries` keeps the first
queries.

`bench/fetch-beir.sh [-d DIR] [scifact nfcorpus fiqa]` downloads and unpacks
the official BEIR zips into `DIR` (default `$QUARRY_BENCH_DATA` or
`bench/data`), skipping datasets already there.

| Dataset | Documents | Test queries | Published BM25 nDCG@10 |
| --- | --- | --- | --- |
| SciFact | 5,183 | 300 | 0.665 |
| NFCorpus | 3,633 | 323 | 0.325 |
| FiQA | 57,638 | 648 | 0.236 |

## Running quarry-bench by hand

You need Postgres with pgvector, ideally ParadeDB (pg_search for BM25):

```sh
docker run -d --name bench-pg -p 5434:5432 -e POSTGRES_HOST_AUTH_METHOD=trust paradedb/paradedb:0.28.0-pg17
export QUARRY_BENCH_DATABASE_URL='postgres://postgres@127.0.0.1:5434/postgres?sslmode=disable'
```

Each run creates its own database (`-isolate db`; it falls back to a schema
when the role may not create databases) and drops it; `-keep` leaves it for
inspection.

```sh
# 10k tier on Postgres and on the SQLite tier
quarry-bench run -passages 10k -out pg-10k.json
quarry-bench run -passages 10k -backend sqlite -out sqlite-10k.json

# 100k tier (the latency gates apply from here)
quarry-bench run -passages 100k -out pg-100k.json

# 1M tier: needs ~6 GiB of database disk and half an hour
quarry-bench run -passages 1m -index-workers 8 -out pg-1m.json

# index-only content mode at full scale
quarry-bench run -passages 100k -content-mode index_only -out pg-100k-io.json

# BEIR
bench/fetch-beir.sh
quarry-bench run -dataset bench/data/scifact -out scifact.json

# side by side
quarry-bench compare pg-10k.json sqlite-10k.json pg-100k.json
```

Without an embedding model, use the default `-embedder hash`. It hashes
words and word pairs, so its "vector" search is a weak second keyword
matcher: vector and hybrid numbers with it test the plumbing (filters,
fusion, latency), not semantic quality, and the hybrid-gain gate is skipped.
A server without a model does not do this: its hybrid searches use keywords.
With a model, point `-embedder openai` at any OpenAI-compatible endpoint:

```sh
docker run -d -p 8080:80 ghcr.io/huggingface/text-embeddings-inference:cpu-1.8 --model-id BAAI/bge-small-en-v1.5 --auto-truncate
quarry-bench run -dataset bench/data/scifact -embedder openai \
  -embed-url http://127.0.0.1:8080/v1 -embed-model BAAI/bge-small-en-v1.5 \
  -embed-cache bench/embed-cache \
  -query-prefix 'Represent this sentence for searching relevant passages: '
```

(E5 models take `-query-prefix 'query: ' -passage-prefix 'passage: '`.)
`-embed-key` or `QUARRY_BENCH_EMBED_KEY` sets a bearer token.

`-require-bm25` makes a server without pg_search an error instead of a
silent fallback to full-text ranking.

### LLM-assisted search

The `assisted` mode measures LLM-assisted hybrid search (`assist: true` in
the API) against any OpenAI-compatible chat endpoint. Each search makes two
model calls, so it gets no warm-up and stays out of the permission sweep
(engine tests check that the model never sees documents the person can't
read). Cap the spend with `-queries`, and run plain `hybrid` in the same
run so both see the same queries:

```sh
export QUARRY_BENCH_ASSIST_KEY=...   # or -assist-key
quarry-bench run -dataset bench/data/scifact -queries 100 -modes hybrid,assisted \
  -embedder openai -embed-url "$EMBED_URL" -embed-model text-embedding-3-small -embed-cache bench/embed-cache \
  -assist-url "$CHAT_URL" -assist-model "$CHAT_MODEL" -out scifact-assist.json
```

The report adds tokens per search (prompt and completion), model calls,
documents picked, and how many searches fell back to plain results because
a model step failed or timed out. Latency for `assisted` is the whole
search, model calls included.

## Tests

Unit tests (`go test ./bench/... ./cmd/quarry-bench/...`) run without
services; the end-to-end tests run when `QUARRY_TEST_DATABASE_URL` is set,
and fail in CI when it is not.

## Gates

`bench/gates.json` lists thresholds; `-gates` names another file and
`-gates ''` runs none. A gate tests one metric from the results (the names
are in `Results.Metrics`: `keyword.ndcg@10`, `hybrid.p95_ms`,
`permissions.leaks`, `index.docs_per_sec`, ...) against a value, or against
another metric plus a value (`ref`), and applies only to the runs its `when`
matches (dataset glob, smallest corpus in passages, embedder `hash` or
`model`, backend). A gate that does not apply, or whose metric was not
measured, is reported as skipped; only failures change the exit status.

| Gate | Threshold | Why |
| --- | --- | --- |
| SciFact / NFCorpus / FiQA keyword matches published BM25 | keyword nDCG@10 >= 0.655 / 0.315 / 0.226 (published BM25 less 0.01) | Keyword search must be a real BM25. Postgres full-text ranking has no inverse document frequency and falls well short (see the full-text run below); falling below these numbers means BM25 is missing or misconfigured (tokenizer, stemming, field weights, chunking). |
| Hybrid beats keyword by 0.02 | hybrid nDCG@10 >= keyword nDCG@10 + 0.02, with a real embedding model | Hybrid is the default mode; it must earn its extra latency. Skipped with the hash embedder. |
| Hybrid and keyword p95 under 150 ms at 100k passages | p95 latency <= 150 ms, corpora of 100k passages or more | The interactive budget for an agent's search call at a realistic company size, at `-concurrency` (4) concurrent searches. |
| No permission leaks | 0 | Any leak is a security bug; the check is independent of Quarry's ACL code. |
| No failed searches | 0 hybrid errors | A run with errors is not a measurement. |
| The limit does not change the first result | 0 of the queries checked | Asking for more results should only add some (`-limit-queries`, limits 1 to 50). |

## Telling a good match from none (December 2026)

Measured on the 1,400 Cranfield abstracts (225 questions on aerodynamics)
and the 36 company documents of `examples/eval/sample` (14 questions), with
three embedding models, SQLite, hybrid mode. "Off topic" is 30 questions
neither set answers, such as "sourdough starter feeding schedule"
(`offTopic` in `superseded.go`). "Older first" adds an older copy of 150
Cranfield documents, a word in fifteen changed, and gives every document a
date at random (`-superseded 150`).

| | bge-small-en-v1.5 | all-MiniLM-L6-v2 | arctic-embed-xs |
| --- | --- | --- | --- |
| nDCG@10, Cranfield | 0.424, was 0.424 | 0.417, was 0.417 | 0.410, was 0.412 |
| nDCG@10, company documents | 1.000, was 1.000 | 1.000, was 1.000 | 1.000, was 1.000 |
| Off topic, documents returned: Cranfield / company | 2.2 / 0.4, was 10 / 10 | 0.9 / 0.0, was 10 / 10 | 0.0 / 0.1, was 10 / 10 |
| Off topic, nothing or only weak matches | 87% / 97% | 93% / 100% | 100% / 100% |
| Answerable, wrongly nothing or only weak matches | 0% / 0% | 0% / 0% | 1.3% / 21% (3 of 14) |
| First result changes with the limit | 0 of 100, was 6 | 0 of 100, was 7 | 0 of 100, was 4 |
| Older copy first | 1 of 150, was 35 | 2 of 150, was 50 | 2 of 150, was 49 |

How the numbers in `engine/relevance.go` were chosen: in standard
deviations above the mean similarity of unrelated texts, the best answer to
a question was at 4.2 or more in the company set for bge and MiniLM, while
the nearest document to an off-topic question was at 2.6 or less for half of
them and at 4.3 or less for 95%. So a match below 4 is called weak, and below
3 it is left out. Leaving out matches below 3 in every search cost up to 0.07
of recall on the company set, so it only happens in a search with no match
above 4; with that no answer was lost there.

A general preference for newer documents (`recency_boost`) was tried as the
default and dropped: at 0.05 an older copy still came first for 30 of 150
(bge), and it cost up to 0.005 nDCG@10 where dates mean nothing. Comparing the
texts instead costs none. Two texts count as versions of one when they share
three quarters of the shorter one's words, leaving out those of the title and
the query, or half when the titles say so ("Refund policy 2020" and "Refund
policy"). A looser rule, with no regard to how well each matches the query,
brought the older copy to 0 of 150 but also put one weekly report above
another that answered the question.

A fourth model, qwen3-embedding-0.6b, run on the company set alone, returned
nothing for any off-topic question and wrongly marked none of the 14.

In keyword mode with no model (synthetic corpus, 10k passages), 93% of
off-topic searches return only weak matches, and so do 8% of the answerable
ones with BM25 (16% with Postgres full-text ranking).

## Results on the development machine (13 December 2026)

4 CPUs, 16 GB; ParadeDB (Postgres 19, pg_search 0.28, pgvector 0.8.7) and
plain Postgres 16 (pgvector 0.6) on the same machine, shared with other
work. Hash embedder (256 dims), concurrency 4. No embedding model or BEIR
download was reachable, so these runs are synthetic only.

| Metric | ParadeDB 10k | Postgres 16 full-text 10k | ParadeDB 100k |
| --- | --- | --- | --- |
| keyword nDCG@10 | 0.841 | 0.529 | 0.823 |
| keyword Recall@10 | 0.770 | 0.599 | 0.744 |
| keyword p50 / p95 / p99 ms | 9.1 / 13.4 / 15.3 | 129 / 742 / 810 | 38.5 / 54.4 / 75.9 |
| hybrid nDCG@10 (hash) | 0.500 | 0.318 | 0.526 |
| hybrid p50 / p95 / p99 ms | 14.3 / 20.1 / 23.6 | 136 / 784 / 854 | 49.8 / 62.4 / 64.9 |
| Permission leaks (results checked) | 0 (11,486) | 0 (11,339) | 0 (11,609) |
| Indexing docs/s (passages/s) | 935 (1,613) | 736 (1,270) | 618 (1,074) |
| Postgres documents + passages | 64 MiB | 59 MiB | 593 MiB |
| Gates | all pass | all pass | all pass |

## Search speed changes measured (Dec 2026)

Synthetic 100k tier, ParadeDB on a 2-vCPU machine, hash embedder, p95 of hybrid search:

| Change | Idle (concurrency 1) | Busy (concurrency 4) | Busy, with an 80 ms query embedding (`-query-embed-delay 80ms`) |
| --- | --- | --- | --- |
| Before | 61 ms | 82 ms | 138 ms |
| Keyword and vector halves side by side, keyword half while the query is embedded | 47 ms | 88 ms (no change within noise) | 105 ms |

The overlap helps most when the embedding model is remote. On two cores
under load the halves compete for the same CPUs, so running them side by
side doesn't help there.
