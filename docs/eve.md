# Connecting an eve agent

An eve agent gets Quarry's `search` and `fetch` tools from one file, on a
self-hosted agent or on Vercel. Each turn searches as the person it runs for.

**1. Make a token for the agent**, with an admin token:

```sh
curl -s https://quarry.example.com/v1/tokens -H "Authorization: Bearer $QUARRY_ADMIN_TOKEN" \
  -d '{"kind": "service", "label": "my-agent"}' | jq -r .token
```

Add `"sources": ["handbook"]` to limit it to some sources. Set the token as
`QUARRY_TOKEN` and Quarry's address as `QUARRY_URL` in the agent's
environment.

**2. Add the connection:**

```ts title="agent/connections/quarry.ts"
import { defineMcpClientConnection, type ConnectionCallbackContext } from "eve/connections";

// Names the person this turn runs as, by the email the agent's sign-in gave.
function principal(ctx: ConnectionCallbackContext): Record<string, string> {
  const caller = ctx.session.auth.current;
  const email = caller?.principalType === "user" ? caller.attributes.email : undefined;
  return typeof email === "string" ? { "X-Quarry-Principal": email } : {};
}

export default defineMcpClientConnection({
  url: `${process.env.QUARRY_URL}/mcp`,
  description: "Company knowledge: search documents, chats and tickets, and read one in full.",
  auth: { getToken: async () => ({ token: process.env.QUARRY_TOKEN! }) },
  headers: principal,
});
```

eve asks `headers` for its value before every request, so in a session several
people share, each turn searches as the person who sent it. Both tools only
read, so they need no approval.

## Who the turn runs as

`X-Quarry-Principal` must be the email the person has in the sources Quarry
indexes. Take it only from `ctx.session.auth.current`, which the agent's
channel verified: never from a message or anything the model writes, since
Quarry trusts whatever the service token's holder names.

- **Slack channel:** set `messageContext: { users: { email: true } }` on
  `slackChannel`. eve then looks up the sender and adds `email` to the turn's
  attributes (the Slack app needs `users:read` and `users:read.email`).
- **Your own app's sign-in:** put the email in the `attributes` your route
  auth returns, as `attributes: { email: user.email }`.
- **No person:** a schedule, a bot, or a sender whose email isn't known sends
  no header and finds public documents only. To let a job search as someone,
  start its session with that person's auth.

## Check it

Ask the agent for something only one person can open, as that person and as
someone else. With `search.log_days` set ([settings](settings.md)),
`GET /v1/search-log` (admin) shows who each search ran as; one with no
`principal` came from a turn that carried no email.

The file type-checks against eve 1.0.0 and 1.18.0, and the MCP client in both
finds and calls the two tools with no other option set.
