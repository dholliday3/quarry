#!/usr/bin/env python3
"""Retrieval eval for Quarry: relevance, permission correctness and latency,
measured through the real HTTP API so every backend is judged the same way.

It pushes a BEIR-format dataset into a new push source on a running Quarry,
spreads the documents over four permission groups, then searches:

- as a person in all four groups, scoring recall@10, recall@50, MRR@10 and
  nDCG@10 against the dataset's relevance judgements;
- as a person in each single group and as nobody, counting any hit that the
  person may not open (a leak; must be 0) and recall@10 over what they may open;
- timing every search (p50, p95, max) and the push (documents per second).

    QUARRY_URL=http://localhost:7700 QUARRY_ADMIN_TOKEN=... \\
        python3 eval.py --label postgres-pgvector

    python3 eval.py --compare results/sqlite-local.json results/postgres-pgvector.json

Only the standard library. See README.md.
"""

import argparse
import hashlib
import io
import json
import math
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
SAMPLE = HERE / "sample"
BEIR_URL = "https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/{name}.zip"
GROUPS = 4
EVERYONE = "all@eval.test"
PAGE = 100
# The server caps a search at this many results (src/search.rs MAX_LIMIT).
MAX_LIMIT = 50


# ---------------------------------------------------------------- dataset


def load_jsonl(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def load_dataset(folder, max_docs=None, max_queries=None):
    folder = Path(folder)
    corpus = load_jsonl(folder / "corpus.jsonl")
    queries = {q["_id"]: q["text"] for q in load_jsonl(folder / "queries.jsonl")}
    qrels = {}
    with open(folder / "qrels" / "test.tsv", encoding="utf-8") as f:
        for i, line in enumerate(f):
            parts = line.rstrip("\n").split("\t")
            if i == 0 and parts[0] == "query-id":
                continue
            q, d, score = parts[0], parts[1], int(parts[2])
            if score > 0:
                qrels.setdefault(q, {})[d] = score
    if max_docs:
        # Keep every judged document, then fill up to max_docs.
        judged = {d for rel in qrels.values() for d in rel}
        keep = [c for c in corpus if c["_id"] in judged]
        rest = [c for c in corpus if c["_id"] not in judged]
        corpus = keep + rest[: max(0, max_docs - len(keep))]
    ids = {c["_id"] for c in corpus}
    qrels = {q: {d: s for d, s in rel.items() if d in ids} for q, rel in qrels.items()}
    qrels = {q: rel for q, rel in qrels.items() if rel and q in queries}
    qids = sorted(qrels)
    if max_queries:
        qids = qids[:max_queries]
    return corpus, {q: queries[q] for q in qids}, {q: qrels[q] for q in qids}


def distractors(corpus, n, seed=7):
    """`n` made-up documents built from the corpus's own words, so they
    compete with the real ones on vocabulary. Deterministic for a given seed."""
    import random

    rng = random.Random(seed)
    words = sorted({w.strip(".,;:()").lower() for c in corpus for w in (c.get("text") or "").split() if len(w) > 3})
    out = []
    for i in range(n):
        title = " ".join(rng.choice(words) for _ in range(3)).capitalize()
        text = " ".join(rng.choice(words) for _ in range(rng.randint(30, 90))) + "."
        out.append({"_id": f"x{i:06d}", "title": title, "text": text})
    return out


def download(name, cache):
    """Fetch a BEIR dataset zip into `cache`; None if the network refuses."""
    target = Path(cache) / name
    if (target / "corpus.jsonl").exists():
        return target
    url = BEIR_URL.format(name=name)
    print(f"Downloading {url} ...", file=sys.stderr)
    try:
        with urllib.request.urlopen(url, timeout=120) as resp:
            data = resp.read()
    except (urllib.error.URLError, OSError) as e:
        print(f"Could not download {name}: {e}. Using the bundled sample instead.", file=sys.stderr)
        return None
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        z.extractall(cache)
    return target


# ---------------------------------------------------------------- Quarry


class Quarry:
    def __init__(self, url, admin):
        self.url = url.rstrip("/")
        self.admin = admin
        self.timings = []

    def call(self, method, path, body=None, token=None, person=None, timed=False):
        headers = {"Authorization": f"Bearer {token or self.admin}", "Content-Type": "application/json"}
        if person:
            headers["X-Quarry-Principal"] = person
        req = urllib.request.Request(
            self.url + path,
            data=None if body is None else json.dumps(body).encode(),
            headers=headers,
            method=method,
        )
        start = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as e:
            sys.exit(f"{method} {path} returned {e.code}: {e.read().decode(errors='replace')}")
        if timed:
            self.timings.append((time.perf_counter() - start) * 1000)
        return json.loads(raw) if raw else None


def group_of(doc_id):
    """A stable group per document, the same on every run and backend."""
    return int(hashlib.sha256(doc_id.encode()).hexdigest()[:8], 16) % GROUPS


def person(g):
    return f"e{g}@eval.test"


def quarry_doc_id(source_id, external_id):
    """Quarry's document id for an item (src/model.rs document_id)."""
    return "doc_" + hashlib.sha256(f"{source_id}\x1f{external_id}".encode()).hexdigest()[:24]


# ---------------------------------------------------------------- metrics


def ndcg_at(ranked, rel, k):
    dcg = sum(rel.get(d, 0) / math.log2(i + 2) for i, d in enumerate(ranked[:k]))
    ideal = sorted(rel.values(), reverse=True)[:k]
    idcg = sum(g / math.log2(i + 2) for i, g in enumerate(ideal))
    return dcg / idcg if idcg else 0.0


def recall_at(ranked, relevant, k):
    return len(set(ranked[:k]) & set(relevant)) / len(relevant) if relevant else 0.0


def mrr_at(ranked, relevant, k):
    for i, d in enumerate(ranked[:k]):
        if d in relevant:
            return 1 / (i + 1)
    return 0.0


def pct(values, p):
    if not values:
        return 0.0
    v = sorted(values)
    return v[min(len(v) - 1, int(round(p / 100 * (len(v) - 1))))]


# ---------------------------------------------------------------- run


def run(args):
    dataset = Path(args.dataset)
    name = dataset.name
    if args.download:
        got = download(args.download, args.cache)
        if got:
            dataset, name = got, args.download
        else:
            dataset, name = SAMPLE, "sample"
    corpus, queries, qrels = load_dataset(dataset, args.max_docs, args.max_queries)
    if args.distractors:
        corpus = corpus + distractors(corpus, args.distractors)
        name = f"{name}+{args.distractors} distractors"
    q = Quarry(args.quarry, args.admin_token)
    stamp = time.strftime("%Y%m%d%H%M%S")
    source = q.call("POST", "/v1/sources", {"kind": "push", "name": f"eval-{args.label}-{stamp}", "config": {}})
    sid = source["id"]

    groups = [
        {"group": f"group:eval:g{g}", "members": [person(g), EVERYONE]} for g in range(GROUPS)
    ]
    q.call("POST", f"/v1/sources/{sid}/documents", {"groups": groups})

    start = time.perf_counter()
    for i in range(0, len(corpus), PAGE):
        page = [
            {
                "external_id": c["_id"],
                "title": c.get("title") or "",
                "text": c.get("text") or "",
                "acl": [f"group:eval:g{group_of(c['_id'])}"],
            }
            for c in corpus[i : i + PAGE]
        ]
        q.call("POST", f"/v1/sources/{sid}/documents", {"upsert": page})
        print(f"\rpushed {min(i + PAGE, len(corpus))}/{len(corpus)}", end="", file=sys.stderr)
    push_seconds = time.perf_counter() - start
    print(file=sys.stderr)

    token = q.call("POST", "/v1/tokens", {"kind": "service", "label": f"eval {args.label}"})["token"]
    to_corpus = {quarry_doc_id(sid, c["_id"]): c["_id"] for c in corpus}
    group = {c["_id"]: group_of(c["_id"]) for c in corpus}

    def search(text, who):
        hits = q.call(
            "POST",
            "/v1/search",
            {"query": text, "limit": MAX_LIMIT, "sources": [sid]},
            token=token,
            person=who,
            timed=True,
        )["results"]
        ranked = []
        for h in hits:
            cid = to_corpus.get(h["document_id"])
            if cid is None:
                sys.exit(f"a hit has an unknown document id {h['document_id']}; the id mapping is wrong")
            ranked.append(cid)
        return ranked

    # Check the id mapping once against the server's own record.
    probe = q.call("GET", f"/v1/documents/{quarry_doc_id(sid, corpus[0]['_id'])}", token=token, person=EVERYONE)
    assert probe["external_id"] == corpus[0]["_id"], "document id mapping disagrees with the server"

    r10, r50, mrr, ndcg = [], [], [], []
    leaks, checks, examples = 0, 0, []
    filtered = []
    for qid, text in queries.items():
        rel = qrels[qid]
        ranked = search(text, EVERYONE)
        r10.append(recall_at(ranked, rel, 10))
        r50.append(recall_at(ranked, rel, MAX_LIMIT))
        mrr.append(mrr_at(ranked, rel, 10))
        ndcg.append(ndcg_at(ranked, rel, 10))
        for g in range(GROUPS):
            mine = search(text, person(g))
            checks += 1
            bad = [d for d in mine if group[d] != g]
            leaks += len(bad)
            if bad and len(examples) < 5:
                examples.append({"query": qid, "person": person(g), "documents": bad[:5]})
            allowed = {d: s for d, s in rel.items() if group[d] == g}
            if allowed:
                filtered.append(recall_at(mine, allowed, 10))
        nobody = search(text, None)
        checks += 1
        leaks += len(nobody)
        if nobody and len(examples) < 5:
            examples.append({"query": qid, "person": None, "documents": nobody[:5]})

    mean = lambda xs: statistics.fmean(xs) if xs else 0.0
    result = {
        "label": args.label,
        "note": args.note,
        "dataset": name,
        "documents": len(corpus),
        "queries": len(queries),
        "source_id": sid,
        "push_seconds": round(push_seconds, 2),
        "docs_per_second": round(len(corpus) / push_seconds, 1) if push_seconds else None,
        "recall@10": round(mean(r10), 4),
        f"recall@{MAX_LIMIT}": round(mean(r50), 4),
        "mrr@10": round(mean(mrr), 4),
        "ndcg@10": round(mean(ndcg), 4),
        "permission_checks": checks,
        "permission_leaks": leaks,
        "leak_examples": examples,
        "permitted_recall@10": round(mean(filtered), 4),
        "search_ms_p50": round(pct(q.timings, 50), 1),
        "search_ms_p95": round(pct(q.timings, 95), 1),
        "search_ms_max": round(max(q.timings), 1) if q.timings else 0.0,
        "searches": len(q.timings),
    }
    out = Path(args.out or HERE / "results" / f"{args.label}.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2) + "\n")
    print(table([result]))
    print(f"\nWrote {out}")
    if leaks:
        print(f"\nPERMISSION LEAKS: {leaks}. Examples: {json.dumps(examples)}")
        sys.exit(2)


ROWS = [
    ("dataset", "Dataset"),
    ("documents", "Documents"),
    ("queries", "Queries"),
    ("recall@10", "Recall@10"),
    (f"recall@{MAX_LIMIT}", f"Recall@{MAX_LIMIT}"),
    ("mrr@10", "MRR@10"),
    ("ndcg@10", "nDCG@10"),
    ("permitted_recall@10", "Recall@10 within one group"),
    ("permission_leaks", "Permission leaks (of checks)"),
    ("search_ms_p50", "Search p50 (ms)"),
    ("search_ms_p95", "Search p95 (ms)"),
    ("search_ms_max", "Search max (ms)"),
    ("docs_per_second", "Indexing (docs/s)"),
]


def table(results):
    head = "| Metric | " + " | ".join(r["label"] for r in results) + " |"
    sep = "| --- |" + " --- |" * len(results)
    lines = [head, sep]
    for key, title in ROWS:
        cells = []
        for r in results:
            v = r.get(key, "")
            if key == "permission_leaks":
                v = f"{v} of {r.get('permission_checks', 0)}"
            cells.append(str(v))
        lines.append(f"| {title} | " + " | ".join(cells) + " |")
    return "\n".join(lines)


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--quarry", default=os.environ.get("QUARRY_URL", "http://localhost:7700"))
    p.add_argument("--admin-token", default=os.environ.get("QUARRY_ADMIN_TOKEN"))
    p.add_argument("--dataset", default=str(SAMPLE), help="a BEIR-format folder")
    p.add_argument("--download", help="a BEIR dataset name to fetch, such as scifact")
    p.add_argument("--cache", default=str(Path.home() / ".cache" / "quarry-eval"))
    p.add_argument("--max-docs", type=int, help="index at most this many documents (judged ones first)")
    p.add_argument("--max-queries", type=int)
    p.add_argument(
        "--distractors",
        type=int,
        default=0,
        help="add this many made-up documents from the corpus's words, to test at scale",
    )
    p.add_argument("--label", default="run", help="names the run, such as postgres-pgvector")
    p.add_argument("--note", default="", help="free text stored with the result, such as the embedder")
    p.add_argument("--out", help="result file; default results/<label>.json")
    p.add_argument("--compare", nargs="+", metavar="RESULT", help="print result files side by side")
    args = p.parse_args()
    if args.compare:
        print(table([json.loads(Path(f).read_text()) for f in args.compare]))
        return
    if not args.admin_token:
        sys.exit("set QUARRY_ADMIN_TOKEN or pass --admin-token")
    run(args)


if __name__ == "__main__":
    main()
