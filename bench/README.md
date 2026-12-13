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

```sh
go build -o quarry-bench ./cmd/quarry-bench
./quarry-bench run -pg-url postgres://postgres@localhost:5432/postgres -passages 10k
```

## What it measures

| Measure | How |
| --- | --- |
| nDCG@10, Recall@10, MRR@10 | BEIR's definitions (pytrec_eval): graded relevance with linear gain, unjudged documents count as 0, the ideal ranking comes from every judgement of the query. Scored per document: Quarry returns documents, each built from its best passages. Synthetic queries are asked as a person who may see the answer, and scored against the judged documents that person may see. |
| Latency p50/p95/p99, QPS | Every query once per mode, `-concurrency` at a time, after `-warmup` unmeasured queries. A search's time includes expanding the person into their permission tokens (one Postgres query), the query embedding and the engine's result assembly, as the API pays for every request; it excludes HTTP. |
| Indexing | Documents and passages per second through `engine.Apply` with `-index-workers` concurrent batches of `-index-batch` documents, embedding included. For Typesense the outbox is then drained to completion (`engine.SyncMirror`) and the drain is timed separately; throughput is over the total. `VACUUM ANALYZE` afterwards (as autovacuum would do soon after a bulk load) is reported but not counted. |
| Permissions (synthetic) | For `-perm-queries` sampled queries, each query is searched in every mode as the asker, a contractor, someone outside the answer's group and a random person. Every result is checked against the generator's own record of who may see what, which never touches Quarry's ACL code. Any result the person may not see, or an id the dataset does not know, is a leak. Also reports Recall@10 of the relevant documents each person may see. |
| Resources | Postgres: `pg_total_relation_size` of `documents` and `passages` with heap, TOAST and every index (`passages_bm25`, `passages_hnsw_<dims>`, ...). Typesense: allocated and resident memory before and after loading (`/metrics.json`), its own counters (`/stats.json`), and disk: `du` of `-typesense-data-dir` when Typesense runs on the same machine, otherwise the whole volume's change, which is noisy. The bench process's RSS and peak RSS. |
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
`bench/data`), skipping datasets already there so CI can cache the folder.

| Dataset | Documents | Test queries | Published BM25 nDCG@10 |
| --- | --- | --- | --- |
| SciFact | 5,183 | 300 | 0.665 |
| NFCorpus | 3,633 | 323 | 0.325 |
| FiQA | 57,638 | 648 | 0.236 |

## Running locally

You need Postgres with pgvector, ideally ParadeDB (pg_search for BM25):

```sh
docker run -d --name bench-pg -p 5434:5432 -e POSTGRES_HOST_AUTH_METHOD=trust paradedb/paradedb:latest
docker run -d --name bench-ts -p 8108:8108 typesense/typesense:30.1 --data-dir /tmp --api-key local-test-key
export QUARRY_BENCH_DATABASE_URL='postgres://postgres@127.0.0.1:5434/postgres?sslmode=disable'
export QUARRY_BENCH_TYPESENSE_URL=http://127.0.0.1:8108 QUARRY_BENCH_TYPESENSE_KEY=local-test-key
```

Each run creates its own database (`-isolate db`; it falls back to a schema
when the role may not create databases) and drops it, and its own Typesense
collection, also dropped; `-keep` leaves both for inspection.

```sh
# 10k tier on each backend
quarry-bench run -passages 10k -out pg-10k.json
quarry-bench run -passages 10k -backend typesense -out ts-10k.json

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
quarry-bench compare pg-10k.json ts-10k.json pg-100k.json
```

Without an embedding model, use the default `-embedder hash`. It hashes
words and word pairs, so its "vector" search is a weak second keyword
matcher: vector and hybrid numbers with it test the plumbing (filters,
fusion, latency), not semantic quality, and the hybrid-gain gate is skipped.
With a model, point `-embedder openai` at any OpenAI-compatible endpoint:

```sh
docker run -d -p 8080:80 ghcr.io/huggingface/text-embeddings-inference:cpu-1.7 --model-id BAAI/bge-small-en-v1.5
quarry-bench run -dataset bench/data/scifact -embedder openai \
  -embed-url http://127.0.0.1:8080/v1 -embed-model BAAI/bge-small-en-v1.5 \
  -query-prefix 'Represent this sentence for searching relevant passages: '
```

(E5 models take `-query-prefix 'query: ' -passage-prefix 'passage: '`.)
`-embed-key` or `QUARRY_BENCH_EMBED_KEY` sets a bearer token.

## In CI

A job per backend, with ParadeDB, Typesense and Text Embeddings Inference as
services and the BEIR folder cached:

```sh
bench/fetch-beir.sh -d "$QUARRY_BENCH_DATA" scifact nfcorpus fiqa
go build -o quarry-bench ./cmd/quarry-bench
EMB='-embedder openai -embed-url http://tei/v1 -embed-model BAAI/bge-small-en-v1.5'
for ds in scifact nfcorpus fiqa; do
  ./quarry-bench run -quiet -dataset "$QUARRY_BENCH_DATA/$ds" $EMB -require-bm25 -out "$ds.json" -md "$ds.md" || status=1
done
./quarry-bench run -quiet -passages 100k $EMB -require-bm25 -out synth-100k.json -md synth-100k.md || status=1
./quarry-bench compare *.json >> "$GITHUB_STEP_SUMMARY"
exit ${status:-0}
```

`-require-bm25` makes a server without pg_search an error instead of a
silent fallback to full-text ranking. Keep the result files as artifacts to
track trends. Unit tests (`go test ./bench/... ./cmd/quarry-bench/...`) run
without services; the end-to-end tests run when `QUARRY_TEST_DATABASE_URL`
(and `QUARRY_TEST_TYPESENSE_URL`, `QUARRY_TEST_TYPESENSE_KEY`) are set, and
fail in CI when they are not.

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

## Results on the development machine (13 December 2026)

4 CPUs, 16 GB; ParadeDB (Postgres 19, pg_search 0.28, pgvector 0.8.7),
plain Postgres 16 (pgvector 0.6) and Typesense 30.1 on the same machine,
shared with other work. Hash embedder (256 dims), concurrency 4. No
embedding model or BEIR download was reachable, so these runs are synthetic
only.

| Metric | ParadeDB 10k | Typesense 10k | Postgres 16 full-text 10k | ParadeDB 100k | Typesense 100k |
| --- | --- | --- | --- | --- | --- |
| keyword nDCG@10 | 0.841 | 0.778 | 0.529 | 0.823 | 0.718 |
| keyword Recall@10 | 0.770 | 0.755 | 0.599 | 0.744 | 0.704 |
| keyword p50 / p95 / p99 ms | 9.1 / 13.4 / 15.3 | 7.7 / 13.3 / 14.5 | 129 / 742 / 810 | 38.5 / 54.4 / 75.9 | 15.2 / 25.9 / 34.7 |
| hybrid nDCG@10 (hash) | 0.500 | 0.602 | 0.318 | 0.526 | 0.572 |
| hybrid p50 / p95 / p99 ms | 14.3 / 20.1 / 23.6 | 10.3 / 16.0 / 18.0 | 136 / 784 / 854 | 49.8 / 62.4 / 64.9 | 37.8 / 61.4 / 77.4 |
| Permission leaks (results checked) | 0 (11,486) | 0 (10,937) | 0 (11,339) | 0 (11,609) | 0 (11,310) |
| Indexing docs/s (passages/s) | 935 (1,613) | 519 (895) | 736 (1,270) | 618 (1,074) | 464 (806) |
| Postgres documents + passages | 64 MiB | 40 MiB | 59 MiB | 593 MiB | 399 MiB |
| Typesense memory added | | 24 MiB | | | 238 MiB |
| Gates | all pass | all pass | all pass | all pass | all pass |
