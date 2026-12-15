#!/usr/bin/env python3
"""Load Quarry with a small company's documents and show who finds what.

It connects a folder source (the docs/ folder next to this script, as the
Quarry server sees it), pushes a few wiki pages with a group, gives two people
their groups, mints a service token, and searches as four people. Safe to run
again: it reuses what already exists.

    QUARRY_URL=http://localhost:7700 QUARRY_ADMIN_TOKEN=... \
    SEED_DOCS_PATH=/seed/docs python3 seed.py

Only the standard library.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request

URL = os.environ.get("QUARRY_URL", "http://localhost:7700").rstrip("/")
ADMIN = os.environ["QUARRY_ADMIN_TOKEN"]
DOCS = os.environ.get("SEED_DOCS_PATH", "/seed/docs")


def call(method, path, body=None, token=ADMIN, person=None):
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    if person:
        headers["X-Quarry-Principal"] = person
    req = urllib.request.Request(
        URL + path,
        data=None if body is None else json.dumps(body).encode(),
        headers=headers,
        method=method,
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
        return json.loads(raw) if raw else None


def wait_for_quarry():
    for _ in range(120):
        try:
            with urllib.request.urlopen(URL + "/healthz", timeout=2):
                return
        except (urllib.error.URLError, ConnectionError):
            time.sleep(1)
    sys.exit(f"Quarry did not answer at {URL}")


def source(kind, name, config):
    for s in call("GET", "/v1/sources")["sources"]:
        if s["name"] == name:
            return s
    return call("POST", "/v1/sources", {"kind": kind, "name": name, "config": config})


def wait_for_sync(source_id):
    for _ in range(120):
        s = next(x for x in call("GET", "/v1/sources")["sources"] if x["id"] == source_id)
        if s["last_error"]:
            sys.exit(f"sync failed: {s['last_error']}")
        if s["last_sync_at"] and not s["syncing"] and not s["sync_requested"]:
            return s
        time.sleep(0.5)
    sys.exit("the folder sync did not finish")


def main():
    wait_for_quarry()

    # acl is who may read files no .quarry-acl covers; it is required.
    folder = source("files", "handbook", {"path": DOCS, "acl": ["public"]})
    call("POST", f"/v1/sources/{folder['id']}/sync")

    # The wiki also reports who is in the folder's groups, so it is granted
    # that namespace as well as its own.
    wiki = source("push", "wiki", {"group_namespaces": ["wiki", "files"]})
    call(
        "POST",
        f"/v1/sources/{wiki['id']}/documents",
        {
            # The folder has no directory of its own, so this source also
            # says who is in the folder's groups.
            "groups": [
                {"group": "group:wiki:eng", "members": ["ivan@acme.com"]},
                {"group": "group:files:finance", "members": ["gina@acme.com"]},
                {"group": "group:files:eng", "members": ["ivan@acme.com"]},
            ],
            "upsert": [
                {
                    "external_id": "deploys",
                    "title": "How we deploy",
                    "text": "Deploys need a green build and one approval. Roll back with the release pipeline's revert button.",
                    "url": "https://wiki.example/deploys",
                    "acl": ["group:wiki:eng"],
                },
                {
                    "external_id": "office",
                    "title": "Office guide",
                    "text": "The office opens at eight. Visitors park in the north garage and sign in at reception.",
                    "url": "https://wiki.example/office",
                    "acl": ["domain:acme.com"],
                },
            ],
            "retain": ["deploys", "office"],
        },
    )

    call("PUT", "/v1/principals/gina@acme.com", {"name": "Gina"})
    call("PUT", "/v1/principals/ivan@acme.com", {"name": "Ivan"})

    s = wait_for_sync(folder["id"])
    service = call("POST", "/v1/tokens", {"kind": "service", "label": "seed"})["token"]

    print(f"Indexed {s['documents']} files and 2 wiki pages.\n")
    for query in ["Q3 revenue forecast", "database failover", "hotel per night", "calibration notes"]:
        print(f"Search: {query!r}")
        for person in ["gina@acme.com", "ivan@acme.com", "hana@acme.com", None]:
            hits = call("POST", "/v1/search", {"query": query, "limit": 3}, token=service, person=person)
            top = [h["title"] for h in hits["results"]]
            print(f"  {person or 'nobody':<15} {', '.join(top) or '(nothing)'}")
        print()
    print("Service token for your agent platform (send X-Quarry-Principal with each request):")
    print(f"  {service}")
    print(f"MCP endpoint: {URL}/mcp")


if __name__ == "__main__":
    main()
