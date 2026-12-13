#!/usr/bin/env python3
"""A Quarry connector that runs outside Quarry, written in plain Python.

It reads an export of a source system (a JSON file here; in real life, the
system's API), maps each document's audience to Quarry ACL tokens, and sends
the full state to a Quarry `push` source:

  1. who is in each team, so team ACL tokens resolve;
  2. every document, in pages (Quarry skips the unchanged ones);
  3. the list of every document id that exists, so Quarry drops the rest.

Run it on a schedule, or whenever the source system changes. It needs only
the standard library. The contract it follows is docs/connectors.md.

    python3 push_connector.py --quarry http://localhost:7700 \
        --token "$TOKEN" --source src_123 --namespace wiki --export export.json

The export looks like:

    {
      "documents": [
        {"id": "42", "title": "Roadmap", "text": "...", "url": "https://...",
         "updated_at": 1765000000,
         "audience": {"everyone": true} | {"people": ["ana@acme.com"]} | {"team": "eng"}}
      ],
      "teams": {"eng": ["ana@acme.com", "ben@acme.com"]}
    }
"""

import argparse
import json
import sys
import urllib.request

PAGE = 100


def acl(audience, namespace):
    """Map the source system's notion of access to Quarry ACL tokens."""
    if audience.get("everyone"):
        return ["public"]
    if "people" in audience:
        return ["user:" + email.lower() for email in audience["people"]]
    if "team" in audience:
        return [f"group:{namespace}:{audience['team']}"]
    raise ValueError(f"unknown audience {audience!r}")


def push(args, body):
    req = urllib.request.Request(
        f"{args.quarry.rstrip('/')}/v1/sources/{args.source}/documents",
        data=json.dumps(body).encode(),
        headers={
            "Authorization": f"Bearer {args.token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.load(resp)


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--quarry", required=True, help="Quarry's base URL")
    p.add_argument("--token", required=True, help="the source's connector token")
    p.add_argument("--source", required=True, help="the push source's id")
    p.add_argument("--export", required=True, help="the source system's export")
    p.add_argument("--namespace", required=True, help="the source's name; team groups become group:<namespace>:<team>")
    args = p.parse_args()

    with open(args.export) as f:
        export = json.load(f)

    totals = {"upserted": 0, "unchanged": 0, "deleted": 0, "groups": 0, "people": 0}

    def add(stats):
        for k in totals:
            totals[k] += stats.get(k, 0)

    # 1. Teams first, so documents shared with a team are visible as soon as they land.
    groups = [
        {"group": f"group:{args.namespace}:{team}", "members": members}
        for team, members in export.get("teams", {}).items()
    ]
    if groups:
        add(push(args, {"groups": groups}))

    # 2. Documents, a page at a time.
    docs = [
        {
            "external_id": str(d["id"]),
            "title": d["title"],
            "text": d["text"],
            "url": d.get("url"),
            "updated_at": d.get("updated_at"),
            "acl": acl(d["audience"], args.namespace),
        }
        for d in export.get("documents", [])
    ]
    for i in range(0, len(docs), PAGE):
        add(push(args, {"upsert": docs[i : i + PAGE]}))

    # 3. Everything that exists now; Quarry removes the rest of this source.
    add(push(args, {"retain": [d["external_id"] for d in docs]}))

    json.dump(totals, sys.stdout)
    print()


if __name__ == "__main__":
    main()
