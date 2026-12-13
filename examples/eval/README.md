# Retrieval eval

`eval.py` measures a running Quarry through its HTTP API, so every backend
(SQLite with the local index, Postgres with pgvector, a future Typesense
index) is judged by the same numbers:

| Measure | How |
| --- | --- |
| Recall@10, Recall@50, MRR@10, nDCG@10 | Every query, searched as a person who may open every document, scored against the dataset's relevance judgements. |
| Permission leaks | Every query again as each of four one-group people and as nobody, counting any hit they may not open. Must be 0; the script exits with status 2 otherwise. |
| Recall@10 within one group | Recall for the one-group people, over the relevant documents they may open. Shows whether permission filtering costs relevance (for example, an approximate vector index that runs out of candidates after filtering). |
| Search p50, p95, max | Every search call, end to end over HTTP. |
| Indexing | Documents per second through the push API, embedding included. |

Documents go into a new `push` source and are spread over four groups
(`group:eval:g0` to `g3`) by a hash of their id, the same on every run.

## Data

- `sample/`: 36 short company-policy documents and 14 questions written in
  other words than the answers. Runs offline, in seconds.
- `--distractors N`: adds N made-up documents built from the corpus's own
  words, so ranking and latency are tested at a realistic size.
- `--download scifact` (or any BEIR dataset name): fetches a public BEIR
  dataset into `~/.cache/quarry-eval`. Falls back to the sample, with a
  message, if the download is blocked. Any BEIR-format folder works with
  `--dataset`.

## Run it

Against `docker compose up` (the admin token defaults to the one in
`docker-compose.yml`):

```sh
QUARRY_URL=http://localhost:7700 QUARRY_ADMIN_TOKEN=qry_local_admin_token_change_me \
  python3 examples/eval/eval.py --distractors 20000 --label postgres-pgvector
```

Against a local binary on SQLite:

```sh
QUARRY_DATA=$(mktemp -d) QUARRY_ADMIN_TOKEN=qry_eval_admin_token_0123456789abcdef \
  QUARRY_ADDR=127.0.0.1:7720 ./target/release/quarry serve &
QUARRY_URL=http://127.0.0.1:7720 QUARRY_ADMIN_TOKEN=qry_eval_admin_token_0123456789abcdef \
  python3 examples/eval/eval.py --distractors 20000 --label sqlite-local
```

Compare runs:

```sh
python3 examples/eval/eval.py --compare results/sqlite-local.json results/postgres-pgvector.json
```

Set `QUARRY_EMBEDDINGS_URL` and `QUARRY_EMBEDDINGS_KEY` on the server to
measure real embeddings; pass `--note` to record which model a run used.

## Adding a backend

Start Quarry with the new backend configured, run `eval.py` with a new
`--label`, and compare its result file with the others. Use a fresh
database or data folder per run: each run adds a source to the default
workspace.
