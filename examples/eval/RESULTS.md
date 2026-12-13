# Results, 13 December 2026

Run with `eval.py` on one development machine: a release build of Quarry
(working tree at commit e096943), Postgres 16 with pgvector 0.6.0 on the same
machine, no network between them. SciFact could not be downloaded here (the
host is blocked from this environment), so the runs use the bundled sample,
alone and with 20,000 distractor documents built from its own words.

| Metric | sqlite-local-sample | postgres-pgvector-sample | sqlite-local | postgres-pgvector |
| --- | --- | --- | --- | --- |
| Dataset | sample | sample | sample+20000 distractors | sample+20000 distractors |
| Documents | 36 | 36 | 20036 | 20036 |
| Queries | 14 | 14 | 14 | 14 |
| Recall@10 | 1.0 | 1.0 | 0.5357 | 0.3214 |
| Recall@50 | 1.0 | 1.0 | 0.8214 | 0.6071 |
| MRR@10 | 0.7857 | 0.9048 | 0.3508 | 0.1399 |
| nDCG@10 | 0.8338 | 0.9286 | 0.3844 | 0.1728 |
| Recall@10 within one group | 1.0 | 1.0 | 0.8125 | 0.5625 |
| Permission leaks (of checks) | 0 of 70 | 0 of 70 | 0 of 70 | 0 of 70 |
| Search p50 (ms) | 1.0 | 19.9 | 37.7 | 43.9 |
| Search p95 (ms) | 1.5 | 27.4 | 60.4 | 87.4 |
| Search max (ms) | 2.1 | 32.4 | 62.4 | 130.5 |
| Indexing (docs/s) | 857.6 | 131.1 | 594.1 | 120.1 |

## Caveats

- **No real embeddings.** No embeddings API key was available, so Quarry
  used its offline hashing embedder, which behaves like a second keyword
  matcher. These numbers compare the keyword engines and the plumbing, not
  semantic search. Rerun with `QUARRY_EMBEDDINGS_URL` set before choosing
  a backend.
- **Small, synthetic data.** 14 questions; the distractors are word salads
  from the corpus's own vocabulary, which is harsher on ranking than real
  documents. Treat the gaps as a direction, not a size.
- **pgvector 0.6.0** has no iterative scan, so a filtered HNSW search can
  return fewer matches than asked for; pgvector 0.8 (in docker compose and
  CI) does not have this limit.
- The Postgres sample run shared its database with the 20,000-document run
  (searches were limited to its own source), so its latency includes the
  larger tables.

## What the numbers say

- **Permissions held everywhere:** 0 leaks in 280 checks across both backends.
- **Postgres keyword ranking is the weak point at scale.** With 20,000
  distractors, nDCG@10 fell to 0.17 on Postgres against 0.38 on the local
  index. Postgres's built-in ranking (`ts_rank_cd`) has no inverse document
  frequency: a distractor that repeats a common query word outranks the
  answer. Checked directly in SQL, keyword search alone put "Rolling back a
  release" at rank 522 for "how do I revert a bad deploy", "Security incident
  reporting" at 516 for the phishing question, and "Remote work equipment"
  at 2,413. Tantivy's BM25 finds these. A BM25 index in or beside Postgres
  (ParadeDB `pg_search`, VectorChord-BM25, Typesense, or Tantivy itself)
  would close this.
- **Indexing on Postgres is about 5 times slower** (120 against 594
  documents a second): each document takes several round trips (store
  write, index write, mark indexed). Batching those would help.
- **Search latency** is similar at 20,000 documents (p50 38 ms local, 44 ms
  Postgres); the local index is much faster on a tiny corpus.

## A crash the harness found

Pushing the sample a second time into the SQLite server that already held
20,000 passages (so the local index had switched to HNSW) panicked the
server mid-request:

```
thread 'tokio-rt-worker' panicked at .../anndists-0.1.5/src/dist/distances.rs:279:5:
assertion failed: dot >= 0.
```

`hnsw_rs`'s `DistDot` computes `1 - dot` for unit vectors and asserts it is
not negative; two identical documents give a dot product a rounding error
above 1. The panic happens while the vector index's write lock is held, so
the lock is poisoned and later searches on that tenant fail too. A distance
that clamps at 0 (or `DistCosine`) fixes it.
